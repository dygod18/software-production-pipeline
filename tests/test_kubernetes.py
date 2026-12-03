import copy
import unittest
from unittest.mock import patch

from spp.kubernetes import KubeAPIError, Kubernetes


OLD = "ghcr.io/example/demo@sha256:" + "a" * 64
NEW = "ghcr.io/example/demo@sha256:" + "b" * 64
ACTION = "deploy-123"
ID_KEY = "spp.dev/action-id"
TIME_KEY = "spp.dev/submitted-at"
STAMP = "2026-01-01T00:00:00+00:00"


def deployment(image=OLD, operation=None):
    annotations = {ID_KEY: operation, TIME_KEY: STAMP} if operation else {}
    return {
        "metadata": {
            "uid": "deployment-123",
            "generation": 7,
            "resourceVersion": "42",
            "annotations": annotations,
        },
        "spec": {
            "replicas": 1,
            "selector": {"matchLabels": {"app": "demo"}},
            "template": {
                "metadata": {"annotations": annotations},
                "spec": {"containers": [{"name": "sidecar", "image": "sidecar"}, {"name": "app", "image": image}]},
            },
        },
        "status": {"observedGeneration": 7, "replicas": 1, "updatedReplicas": 1, "readyReplicas": 1, "availableReplicas": 1},
    }


def pods(image=NEW, operation=ACTION, runtime_image=None):
    runtime_image = image if runtime_image is None else runtime_image
    return {
        "items": [
            {
                "metadata": {
                    "name": "demo-pod",
                    "uid": "pod-123",
                    "annotations": {ID_KEY: operation},
                    "ownerReferences": [{"kind": "ReplicaSet", "uid": "rs-123", "controller": True}],
                },
                "spec": {"containers": [{"name": "app", "image": image}]},
                "status": {
                    "conditions": [{"type": "Ready", "status": "True", "lastTransitionTime": STAMP}],
                    "containerStatuses": [{"name": "app", "imageID": "docker-pullable://" + runtime_image, "ready": True}],
                },
            },
        ],
    }


def replica_sets():
    return {
        "items": [
            {"metadata": {
                "uid": "rs-123",
                "ownerReferences": [{"kind": "Deployment", "uid": "deployment-123", "controller": True}],
            }},
        ],
    }


class KubernetesTests(unittest.TestCase):
    def setUp(self):
        target = {"namespace": "trial", "deployment": "demo", "container": "app", "health_url": "http://demo/ready"}
        self.kube = Kubernetes({"staging": target, "production": target}, {})
        mock = patch.object(self.kube, "_request")
        self.request = mock.start()
        self.addCleanup(mock.stop)

    def test_deploy_uses_atomic_preconditions_and_named_container(self):
        self.request.side_effect = [deployment(), deployment(NEW, ACTION)]
        result = self.kube.deploy("staging", NEW, ACTION, expected_uid="deployment-123", expected_image=OLD)
        method, path = self.request.call_args.args
        ops = self.request.call_args.kwargs["body"]
        self.assertEqual((method, path), ("PATCH", "/apis/apps/v1/namespaces/trial/deployments/demo"))
        self.assertIn({"op": "test", "path": "/metadata/uid", "value": "deployment-123"}, ops)
        self.assertIn({"op": "test", "path": "/metadata/resourceVersion", "value": "42"}, ops)
        self.assertIn({"op": "test", "path": "/spec/template/spec/containers/1/image", "value": OLD}, ops)
        self.assertIn({"op": "replace", "path": "/spec/template/spec/containers/1/image", "value": NEW}, ops)
        self.assertEqual(result["status"], "RUNNING")

    def test_changed_baseline_blocks_without_writing(self):
        self.request.return_value = deployment(NEW)
        result = self.kube.deploy("staging", NEW, ACTION, expected_uid="deployment-123", expected_image=OLD)
        self.assertEqual(result["status"], "UNKNOWN")
        self.assertEqual([call.args[0] for call in self.request.call_args_list], ["GET"])

    def test_changed_generation_blocks_without_writing(self):
        self.request.return_value = deployment()
        result = self.kube.deploy(
            "staging", NEW, ACTION, expected_uid="deployment-123", expected_image=OLD, expected_generation=6,
        )
        self.assertEqual(result["status"], "UNKNOWN")
        self.assertEqual([call.args[0] for call in self.request.call_args_list], ["GET"])

    def test_same_operation_on_a_replaced_deployment_is_not_receipt(self):
        live = deployment(NEW, ACTION)
        live["metadata"]["uid"] = "replacement"
        self.request.return_value = live
        result = self.kube.deploy("staging", NEW, ACTION, expected_uid="deployment-123", expected_image=OLD)
        self.assertEqual(result["status"], "UNKNOWN")
        self.assertEqual([call.args[0] for call in self.request.call_args_list], ["GET"])

    def test_preflight_confirms_patch_permission_without_applying_changes(self):
        self.request.side_effect = [deployment(), replica_sets(), pods(), deployment()] * 2
        with patch.object(self.kube, "_health_status", return_value=204) as health:
            result = self.kube.preflight()
        self.assertEqual(result["status"], "SUCCEEDED")
        self.assertEqual(health.call_count, 2)
        self.assertEqual(result["production"]["http_status"], 204)
        writes = [call for call in self.request.call_args_list if call.args[0] == "PATCH"]
        self.assertEqual(len(writes), 2)
        for call in writes:
            self.assertTrue(call.args[1].endswith("?dryRun=All"))
            self.assertEqual(call.kwargs["body"], [{"op": "test", "path": "/metadata/uid", "value": "deployment-123"}])

    def test_preflight_identifies_the_unhealthy_target(self):
        self.request.side_effect = [deployment(), replica_sets(), pods(), deployment()] * 2
        with patch.object(self.kube, "_health_status", side_effect=[KubeAPIError(None), 404]):
            result = self.kube.preflight()
        self.assertEqual(result["status"], "INCONCLUSIVE")
        self.assertEqual(result["staging"]["reason"], "Health endpoint is unreachable from the controller")
        self.assertEqual(result["production"]["reason"], "Health endpoint returned HTTP 404")

    def test_stored_operation_inspects_without_writing_and_checks_runtime_digest(self):
        live = deployment(NEW, ACTION)
        self.request.side_effect = [live, replica_sets(), pods(), live]
        result = self.kube.deploy("staging", NEW, ACTION, expected_uid="deployment-123", expected_image=OLD)
        self.assertEqual(result["status"], "SUCCEEDED")
        self.assertEqual(result["deployed_at"], STAMP)
        self.assertEqual(result["pods"][0]["digest"], NEW.split("@")[1])
        self.assertTrue(all(call.args[0] == "GET" for call in self.request.call_args_list))

    def test_different_running_digest_is_not_success(self):
        self.request.side_effect = [deployment(NEW, ACTION), replica_sets(), pods(runtime_image=OLD)]
        result = self.kube.inspect_deploy("staging", NEW, ACTION)
        self.assertEqual(result["status"], "INCONCLUSIVE")

    def test_unrelated_pods_are_ignored(self):
        observed = pods()
        observed["items"][0]["metadata"]["ownerReferences"][0]["uid"] = "different"
        self.request.side_effect = [deployment(NEW, ACTION), replica_sets(), observed]
        result = self.kube.inspect_deploy("staging", NEW, ACTION)
        self.assertEqual(result["status"], "RUNNING")

    def test_conflict_or_lost_response_is_not_retried(self):
        for status in (409, 422, None):
            with self.subTest(status=status):
                self.request.reset_mock()
                self.request.side_effect = [deployment(), KubeAPIError(status)]
                result = self.kube.deploy("staging", NEW, ACTION, expected_uid="deployment-123", expected_image=OLD)
                self.assertEqual(result["status"], "UNKNOWN")
                self.assertEqual([call.args[0] for call in self.request.call_args_list], ["GET", "PATCH"])

    def test_smoke_uses_retained_pod_identity_and_separate_http_health(self):
        live = deployment(NEW, ACTION)
        self.request.side_effect = [live, replica_sets(), pods(), live, live]
        with patch.object(self.kube, "_health_status", return_value=204) as health:
            result = self.kube.smoke("staging", NEW)
        health.assert_called_once_with("http://demo/ready")
        self.assertEqual(result["status"], "SUCCEEDED")
        self.assertEqual(result["http_status"], 204)
        self.assertIn("observed_at", result)

    def test_smoke_refuses_health_for_an_unverified_workload(self):
        self.request.return_value = deployment(OLD)
        with patch.object(self.kube, "_health_status") as health:
            result = self.kube.smoke("staging", NEW)
        health.assert_not_called()
        self.assertEqual(result["status"], "INCONCLUSIVE")

    def test_snapshot_does_not_mutate_workload_document(self):
        live = deployment()
        original = copy.deepcopy(live)
        self.request.return_value = live
        current = self.kube.current("staging")
        self.assertEqual(current["image"], OLD)
        self.assertEqual(current["uid"], "deployment-123")
        self.assertEqual(live, original)
