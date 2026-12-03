"""Shared runtime primitives for Pi Agent LangGraph workflows.

Business graphs intentionally live outside the core modules exported here.  This
package owns stable state contracts and the persistence boundaries that those
graphs depend on.
"""

from .state import WorkflowState, new_workflow_state

__all__ = ["WorkflowState", "new_workflow_state"]
