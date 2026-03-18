import logging
from .settings import SETTINGS


def configure_logging(name: str):
    logging.basicConfig(
        level=getattr(logging, SETTINGS.log_level.upper(), logging.INFO),
        format=f'%(asctime)s %(levelname)s [{name}] %(message)s'
    )
    return logging.getLogger(name)
