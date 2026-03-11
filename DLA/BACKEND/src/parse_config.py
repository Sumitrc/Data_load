import configparser
import os
base_dir = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))

def parse_config(filename):
    """
    Reads configuration from a provided filename.
    Returns a dictionary with section names as keys.
    """
    config = configparser.ConfigParser()

    if not os.path.exists(filename):
        raise FileNotFoundError(f"Config file not found: {filename}")
        
    config.read(filename)

    parsed_config = {}
    for section in config.sections():
        parsed_config[section.lower()] = dict(config.items(section))

    return parsed_config


def save_config(source, cloud, target, credentials):
    """
    Saves credentials to a .cfg file.
    credentials should be a dict where keys are section names and values are dicts of items.
    """
    config = configparser.ConfigParser()

    for section, items in credentials.items():
        config[section] = items

    # Assuming a config directory relative to the project root
    # Using the absolute path to ensure consistency
   

    
    config_dir = os.path.join(base_dir, "config")
    os.makedirs(config_dir, exist_ok=True)
    
    filename = f"{source}_{cloud}_{target}.cfg"
    config_path = os.path.join(config_dir, filename)

    with open(config_path, 'w') as configfile:
        config.write(configfile)
    
    return config_path