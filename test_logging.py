
from logging_config import get_logger

logger = get_logger("logging_test")

logger.debug("Debugging information")
logger.info("ETL pipeline started")
logger.warning("Some records need attention")
logger.error("Example error message")
logger.critical("Example critical failure")

print("Logging test completed")
