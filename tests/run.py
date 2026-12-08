import json
import sys
import unittest

from tests.support import LOGS

suite = unittest.defaultTestLoader.discover('tests')
result = unittest.TextTestRunner(verbosity=2).run(suite)
print(json.dumps({'children': LOGS}, ensure_ascii=False))
sys.exit(not result.wasSuccessful())
