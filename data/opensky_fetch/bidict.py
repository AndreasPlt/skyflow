
class bidict(dict):
    def __init__(self, *args, **kwargs):
        super(bidict, self).__init__(*args, **kwargs)
        self.inverse = {}
        for key, value in self.items():
            if value in self.inverse:
                raise ValueError(f"Duplicate value {value} for keys {self.inverse[value]} and {key}")
            self.inverse[value] = key

    def __setitem__(self, key, value):
        if value in self.inverse:
            raise ValueError(f"Duplicate value {value} for keys {self.inverse[value]} and {key}")

        if key in self:
            self.inverse[self[key]].remove(key)
        super(bidict, self).__setitem__(key, value)
        self.inverse[value] = key

    def __delitem__(self, key):
        if self[key] in self.inverse:
            del self.inverse[self[key]]
        super(bidict, self).__delitem__(key)