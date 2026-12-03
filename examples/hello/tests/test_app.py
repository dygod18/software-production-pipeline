from src.app import greeting


def test_public_response_supports_existing_clients():
    assert greeting().startswith("Hello")
    assert greeting().endswith(".")
