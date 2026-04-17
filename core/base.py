from dataclasses import dataclass , field

@dataclass
class CheckResult:
    check_name : str
    column     : str
    status     : str
    violations : int  = 0
    severity   : str  = "medium"
    dataset    : str  = ""
    message    : str  = ""


@dataclass
class Rule:
    dataset_name : str
    column_name  : str
    check_type   : str
    params       : dict = field(default_factory=dict)
    severity     : str  = "medium"
    active       : str  = "Y"
    description  : str  = ""

    def is_active(self) -> bool:
        return self.active.strip().upper() == "Y"