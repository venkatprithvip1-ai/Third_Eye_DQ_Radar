from core.config_parser import ConfigParser, DatasetRegistry

# Test 1: Load dataset info
registry = DatasetRegistry()
info = registry.get_dataset_info('employees')
print('Dataset info:', info)

# Test 2: Load rules
parser = ConfigParser(info['rules_config'])
rules = parser.parse()
print()
print('First rule:', rules[0])
