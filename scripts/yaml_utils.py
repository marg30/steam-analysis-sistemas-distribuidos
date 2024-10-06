"""Module containing utilities to work with YAML files"""

def load_yaml(file_path):
    with open(file_path, "r") as file:
        return parse_yaml(file.read())

def parse_yaml(yaml_str):
    result = {}
    current_dict = result
    stack = []
    current_indent = -1

    for line in yaml_str.splitlines():
        if not line.strip() or line.strip().startswith("#"):
            continue  # skip empty lines and comments

        indent = len(line) - len(line.lstrip())
        key_value = line.strip().split(":", 1)
        print(line)
        if len(key_value) == 2:
            key, value = key_value[0].strip(), key_value[1].strip()

            if indent > current_indent:
                stack.append(current_dict)
                current_indent = indent
            elif indent < current_indent:
                stack.pop()
                while indent < current_indent and stack:
                    current_dict = stack.pop()
                    current_indent -= 2  # assuming indentation of 2 spaces
            if not value:
                current_dict[key] = {}
                current_dict = current_dict[key]
            else:
                current_dict[key] = value
        else:
            raise ValueError("Invalid YAML format")

    return result
