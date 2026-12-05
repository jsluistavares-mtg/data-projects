"""Lê os modelos SQL e substitui datas e caminhos já validados."""

from src.config import PROJECT_ROOT

MODELS = PROJECT_ROOT / "models"


def render_model(filename: str, replacements: dict[str, str]) -> str:
    path = MODELS / filename
    if not path.is_file():
        raise FileNotFoundError(f"modelo nao encontrado: {path}")
    text = path.read_text(encoding="utf-8")
    for key, value in replacements.items():
        if not (key.startswith("__") and key.endswith("__")):
            raise ValueError(f"placeholder invalido: {key}")
        if "`" in value or "__" in value:
            raise ValueError(f"valor invalido para {key}")
        text = text.replace(key, value)
    if "__" in text:
        raise RuntimeError(f"placeholder nao substituido em {filename}")
    return text


def execute_model(spark, filename: str, replacements: dict[str, str]) -> None:
    spark.sql(render_model(filename, replacements))


def read_model(spark, filename: str, replacements: dict[str, str]):
    return spark.sql(render_model(filename, replacements))
