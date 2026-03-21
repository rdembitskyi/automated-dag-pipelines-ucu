from dataclasses import asdict, dataclass


@dataclass
class Weather:
    city: str
    country: str
    temperature: float
    humidity: float
    cloudiness: float
    wind_speed: float
    timestamp: str

    def to_dict(self):
        return asdict(self)
