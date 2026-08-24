"""API process entry point with unified JSON logging."""

import uvicorn


def run() -> None:
    """Serve the API while preserving Resilio's root logging configuration."""

    uvicorn.run(
        "resilio.main:app",
        host="0.0.0.0",
        port=8000,
        log_config=None,
    )


if __name__ == "__main__":
    run()
