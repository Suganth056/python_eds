# services/log_type_manager.py
from typing import List, Dict, Optional
from config.settings import (
    NullType, HighValueType, EmptyType, TimeCorrectionType,
    TimeFillingType, ZeroType, ValueDecreaseType, PRIORITY_MAP
)

class LogTypeManager:
    """Dynamic log type management"""
   
    def __init__(self):
        self.type_info = {}
        self.type_colors = {}
        self.initialize_defaults()
   
    def initialize_defaults(self):
        """Initialize default types from settings"""
        self.type_info = {
            NullType: {"name": "NULL", "priority": PRIORITY_MAP.get(NullType, 1)},
            HighValueType: {"name": "HIGH VALUE", "priority": PRIORITY_MAP.get(HighValueType, 1)},
            EmptyType: {"name": "Empty Data", "priority": PRIORITY_MAP.get(EmptyType, 1)},
            TimeCorrectionType: {"name": "Time Correction", "priority": PRIORITY_MAP.get(TimeCorrectionType, 1)},
            TimeFillingType: {"name": "Time Filling", "priority": PRIORITY_MAP.get(TimeFillingType, 1)},
            ZeroType: {"name": "Zero", "priority": PRIORITY_MAP.get(ZeroType, 1)},
            ValueDecreaseType: {"name": "Value Decrease", "priority": PRIORITY_MAP.get(ValueDecreaseType, 2)},
        }
       
        self.type_colors = {
            NullType: '#3b82f6',
            HighValueType: '#ef4444',
            EmptyType: '#10b981',
            TimeCorrectionType: '#f59e0b',
            TimeFillingType: '#8b5cf6',
            ZeroType: '#ec4899',
            ValueDecreaseType: '#f97316',
        }
   
    def get_all_types(self) -> List[int]:
        """Get all log type numbers"""
        return list(self.type_info.keys())
   
    def get_type_name(self, type_num: int) -> str:
        """Get name for log type"""
        return self.type_info.get(type_num, {}).get("name", f"Type {type_num}")
   
    def get_type_color(self, type_num: int) -> str:
        """Get color for log type"""
        return self.type_colors.get(type_num, self._generate_color(type_num))
   
    def _generate_color(self, type_num: int) -> str:
        """Generate color for unknown types"""
        colors = ['#14b8a6', '#84cc16', '#06b6d4', '#8b5cf6', '#ec4899',
                 '#f97316', '#64748b', '#ef4444', '#10b981', '#3b82f6']
        return colors[type_num % len(colors)]
   
    def add_type(self, type_num: int, name: str, priority: int = 1, color: Optional[str] = None):
        """Add or update a log type"""
        self.type_info[type_num] = {"name": name, "priority": priority}
        if color:
            self.type_colors[type_num] = color
        else:
            self.type_colors[type_num] = self._generate_color(type_num)

# Global log type manager instance
log_type_manager = LogTypeManager()