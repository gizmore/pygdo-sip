from gdo.core.GDT_String import GDT_String


class GDT_Phone(GDT_String):
    def __init__(self, name: str = 'phone'):
        super().__init__(name)
        self.ascii().minlen(7).maxlen(32).pattern(r'^[0-9]{7,32}$')
        self._input_type = 'tel'

    def val(self, val: str | list | None):
        if isinstance(val, list) and not self._multiple:
            val = val[0] if val else None
        if isinstance(val, str):
            # Keep malformed input for normal field validation and redisplay.
            val = self.to_value(val) or val
        return super().val(val)

    def to_val(self, value: str | None) -> str | None:
        if value is None or value == '':
            return None
        number = self.normalize_number(value)
        if number is None:
            raise ValueError('Invalid phone number.')
        return number

    def to_value(self, val: str | None) -> str | None:
        return self.normalize_number(val)

    def value(self, value: str | None):
        # GDT_Field.value caches the given value; use the canonical value there too.
        return super().value(self.to_val(value))

    def validate(self, val: str | None) -> bool:
        if val is None or val == '':
            return super().validate(val)
        number = self.to_value(val)
        return super().validate(number) if number is not None else self.error('err_sip_invalid_phone')

    def html_pattern(self) -> str:
        # The storage pattern is digits-only; the form also accepts formatted input.
        return ''

    @staticmethod
    def normalize_number(value: object) -> str | None:
        """Normalize a dial string, keeping the international 00 prefix."""
        if not isinstance(value, str):
            return None
        value = value.strip()
        if value.startswith('+'):
            value = f'00{value[1:]}'
        if not value or '+' in value or any(char not in '0123456789 ()-./' for char in value):
            return None
        number = ''.join(char for char in value if char.isdigit())
        return number if 7 <= len(number) <= 32 else None
