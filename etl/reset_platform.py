from pathlib import Path
import os
import shutil
import stat


def _remove_readonly(func, path, exc_info):
    """Entfernt ggf. Read-only-Attribut unter Windows und wiederholt den Löschversuch."""
    os.chmod(path, stat.S_IWRITE)
    func(path)


def reset_platform(platform_root: Path = Path("data_platform")) -> None:
    """Löscht alle generierten Layer-Daten und Metadaten für einen sauberen Neustart."""
    targets = [
        platform_root / "gold",
        platform_root / "silver",
        platform_root / "bronze",
        platform_root / "metadata" / "platform_catalog.duckdb",
    ]

    for target in targets:
        if target.is_dir():
            shutil.rmtree(target, onerror=_remove_readonly)
            print(f"Ordner gelöscht: {target}")
        elif target.is_file():
            os.chmod(target, stat.S_IWRITE)
            target.unlink()
            print(f"Datei gelöscht: {target}")

    print("Reset abgeschlossen. Ausgangsdaten in /files bleiben unberührt.")


if __name__ == "__main__":

    root_directory = Path.cwd().parent if Path.cwd().name == "etl" else Path.cwd()
    os.chdir(root_directory)

    reset_platform()