"""数据库序列块分配故障切换校验器。"""

from .cluster import SequenceCluster, FailoverHandle
from .limits import FailoverLimits
from .protocol import AllocationRecord, BlockTicket, GenerationFence, UniqueLedger
from .validator import run_validation

__all__ = [
    "SequenceCluster",
    "FailoverHandle",
    "FailoverLimits",
    "AllocationRecord",
    "BlockTicket",
    "GenerationFence",
    "UniqueLedger",
    "run_validation",
]

__version__ = "1.0.0"
