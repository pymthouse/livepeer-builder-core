"""Token prices stay exact, and a tokens payment is not signed without its pair ceiling."""

import ast
from pathlib import Path

SRC = Path(__file__).resolve().parents[2] / "src" / "livepeer_builder"
TOKEN_FUNCTIONS = {"_token_ceiling", "dumps_exact", "sign_token_payment", "assemble"}


def _functions(path: Path) -> list[ast.FunctionDef | ast.AsyncFunctionDef]:
    kinds = (ast.FunctionDef, ast.AsyncFunctionDef)
    return [node for node in ast.walk(ast.parse(path.read_text())) if isinstance(node, kinds)]


def test_token_prices_are_never_floats() -> None:
    for name in (
        "adapters/token_billing/funding.py",
        "adapters/token_billing/reply.py",
        "adapters/runner_price.py",
    ):
        for node in _functions(SRC / name):
            if node.name not in TOKEN_FUNCTIONS:
                continue
            called = [
                child.func.id
                for child in ast.walk(node)
                if isinstance(child, ast.Call) and isinstance(child.func, ast.Name)
            ]
            assert "float" not in called, (
                f"{name}:{node.name} calls float(). A token price is a Decimal; "
                "encode it with dumps_exact, which writes the decimal digits."
            )


def test_a_token_payment_is_not_signed_without_the_pair_ceiling() -> None:
    path = SRC / "adapters/token_billing/funding.py"
    sign = next(node for node in _functions(path) if node.name == "sign_token_payment")
    checks_pair = False
    for statement in sign.body:
        for child in ast.walk(statement):
            call = child.func.id if isinstance(child, ast.Call) and isinstance(child.func, ast.Name) else ""
            if call == "_post_json":
                assert checks_pair, (
                    "sign_token_payment posts to the signer before _has_pair. "
                    "Refuse a tokens payment that has no input and output ceiling, and post nothing."
                )
            if call == "_has_pair":
                checks_pair = True
    assert checks_pair, "sign_token_payment must call _has_pair before it asks the signer to sign."


def test_a_token_payment_is_not_signed_past_the_job_s_limits() -> None:
    """Every signature passes ``check_counts`` (D94 (11)): the meter is the orchestrator's word, so what a
    job may sign is checked against its own limits before the signer is asked."""
    path = SRC / "adapters/token_billing/funding.py"
    sign = next(node for node in _functions(path) if node.name == "sign_token_payment")
    checked = False
    for statement in sign.body:
        for child in ast.walk(statement):
            call = child.func.id if isinstance(child, ast.Call) and isinstance(child.func, ast.Name) else ""
            if call == "_post_json":
                assert checked, (
                    "sign_token_payment posts to the signer before check_counts. "
                    "Check the counts against the job's input bound, output cap and delivery first."
                )
            if call == "check_counts":
                checked = True
    assert checked, "sign_token_payment must call check_counts before it asks the signer to sign."
