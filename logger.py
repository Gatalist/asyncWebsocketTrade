import logging
from logging.handlers import RotatingFileHandler
import os


def get_file_handler(name: str = None, level: int = logging.WARNING) -> logging.FileHandler:
    # getting upper directory
    root_dir = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
    log_folder_path = os.path.join(root_dir, "logs")
    # Check if the directory exists
    if not os.path.exists(log_folder_path):
        # Create the directory if it does not exist
        os.makedirs(log_folder_path)
    file_handler = RotatingFileHandler(
        filename=os.path.join(log_folder_path, f"{name}.log"),
        maxBytes=10 * 1024 * 1024,
        backupCount=5
    )
    file_handler.setLevel(level)
    log_formatter = logging.Formatter(
        "%(levelname) -6s %(asctime)s %(filename) -18s %(funcName) -25s %(lineno) -5d: %(message)s"
    )
    file_handler.setFormatter(log_formatter)
    return file_handler


def get_console_handler(level: int) -> logging.StreamHandler:
    console_handler = logging.StreamHandler()
    console_handler.setLevel(level)
    log_formatter = logging.Formatter(
        "%(levelname) -6s %(asctime)s %(filename) -18s %(funcName) -25s %(lineno) -5d: %(message)s"
    )
    # set up console handler and formatter
    console_handler.setFormatter(log_formatter)
    return console_handler


def get_logger(name: str = None) -> logging.Logger:
    """
    Get or create a logger object for the current module.
    This function sets up a logger with a file handler and a console handler.
    It returns the logger object.
    Parameters:
        name: The name of the logger. Files will be saved as ".logs/{name}.log".
    Returns:
        logger: A logger object for the current module.
    """

    # setting up logger
    logger = logging.getLogger(name)
    if not logger.handlers:

        file_handler = get_file_handler(name, logging.WARNING)
        logger.addHandler(file_handler)
        console_handler = get_console_handler(logging.DEBUG)
        logger.addHandler(console_handler)
        logger.setLevel(logging.DEBUG)

    return logger
