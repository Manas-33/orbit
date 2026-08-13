from orbit_worker.config import load_config
from orbit_worker.worker import OrbitWorker


def main() -> None:
    worker = OrbitWorker(load_config())
    worker.run()


if __name__ == "__main__":
    main()
