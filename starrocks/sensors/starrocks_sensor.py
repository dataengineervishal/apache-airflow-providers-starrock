"""
Dummy Sensor for StarRocks.

This is a placeholder implementation.
Replace with logic appropriate for your use case.
"""

from airflow.sensors.base import BaseSensorOperator

class StarRocksSensor(BaseSensorOperator):
    """
    Dummy StarRocks Sensor.
    
    Intended to be extended with actual StarRocks condition checks.
    """

    template_fields = ("sql",)

    def __init__(self, sql, **kwargs):
        super().__init__(**kwargs)
        self.sql = sql

    def poke(self, context):
        """
        Placeholder poke method.
        Always returns False for now.
        """
        return False
