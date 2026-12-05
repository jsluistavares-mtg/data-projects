"""Sessão Spark local com Delta Lake."""

from __future__ import annotations

import os
import sys
import tempfile
from pathlib import Path

_SESSION = None


def _with_winutils(home: Path) -> bool:
    return (home / "bin" / "winutils.exe").exists()


def ensure_hadoop() -> Path:
    current = os.environ.get("HADOOP_HOME", "").strip()
    home = Path(current) if current else None
    if home is None or not _with_winutils(home):
        candidate = Path(os.environ.get("LOCALAPPDATA", "")) / "hadoop-3.5.0"
        if not _with_winutils(candidate):
            raise RuntimeError(
                "HADOOP_HOME nao esta definido e winutils.exe nao foi encontrado. "
                "No Windows o PySpark 4.2 precisa do winutils do Hadoop 3.5 em "
                "%HADOOP_HOME%\\bin. O executavel nao faz parte deste repositorio."
            )
        home = candidate
    os.environ["HADOOP_HOME"] = str(home)
    os.environ["hadoop.home.dir"] = str(home)
    os.environ["PATH"] = str(home / "bin") + os.pathsep + os.environ.get("PATH", "")
    print(f"HADOOP_HOME={home}")
    return home


def ensure_java() -> None:
    current = os.environ.get("JAVA_HOME", "").strip()
    if current and (Path(current) / "bin" / "java.exe").exists():
        return
    roots = [
        Path(os.environ.get("LOCALAPPDATA", "")) / "jdks",
        Path(r"C:\Program Files\Eclipse Adoptium"),
        Path(r"C:\Program Files\Java"),
    ]
    candidates: list[Path] = []
    for root in roots:
        if not root.exists():
            continue
        for child in root.iterdir():
            if child.is_dir() and (child / "bin" / "java.exe").exists():
                candidates.append(child)
    preferred = [path for path in candidates if "21" in path.name]
    chosen = sorted(preferred or candidates)
    if not chosen:
        raise RuntimeError(
            "JAVA_HOME nao esta definido e nenhum JDK foi encontrado. "
            "Instale o Temurin JDK 21 e exporte JAVA_HOME."
        )
    home = chosen[-1]
    os.environ["JAVA_HOME"] = str(home)
    os.environ["PATH"] = str(home / "bin") + os.pathsep + os.environ.get("PATH", "")
    print(f"JAVA_HOME={home}")


def get_spark():
    global _SESSION
    if _SESSION is not None:
        return _SESSION
    ensure_java()
    hadoop_home = ensure_hadoop()
    os.environ["PYSPARK_PYTHON"] = sys.executable
    os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable

    from delta import configure_spark_with_delta_pip
    from pyspark.sql import SparkSession

    scratch = Path(tempfile.gettempdir()) / "ecommerce-orders-spark"
    warehouse = scratch / "warehouse"
    derby = scratch / "derby"
    warehouse.mkdir(parents=True, exist_ok=True)
    derby.mkdir(parents=True, exist_ok=True)
    # Escrita local sem o checksum nativo do Hadoop. O log do Delta é a transação.
    builder = (
        SparkSession.builder.master("local[*]")
        .appName("ecommerce-orders")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config(
            "spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog",
        )
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.ui.enabled", "false")
        .config("spark.ui.showConsoleProgress", "false")
        .config("spark.driver.host", "127.0.0.1")
        .config("spark.driver.bindAddress", "127.0.0.1")
        .config("spark.sql.warehouse.dir", warehouse.as_posix())
        .config(
            "spark.driver.extraJavaOptions",
            f"-Dderby.system.home={derby.as_posix()} -Dhadoop.home.dir={hadoop_home.as_posix()}",
        )
        .config(
            "spark.hadoop.fs.file.impl",
            "org.apache.hadoop.fs.RawLocalFileSystem",
        )
    )
    _SESSION = configure_spark_with_delta_pip(builder).getOrCreate()
    _SESSION.sparkContext.setLogLevel("ERROR")
    return _SESSION


def stop_spark() -> None:
    global _SESSION
    if _SESSION is not None:
        _SESSION.stop()
        _SESSION = None
