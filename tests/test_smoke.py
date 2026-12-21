import sys
from unittest.mock import patch

from src.sre_log_pipeline.main import main


def test_main_runs():
    with patch.object(sys, "argv", ["sre-log-pipeline"]):
        main()
