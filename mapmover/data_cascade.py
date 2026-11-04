"""
Data Cascade Module

Handles cascading (fallback to parent) and aggregation (roll up children) logic
for indicator data queries.

Cascade DOWN: When data missing for a location, use parent's data
  "What is GDP of Los Angeles?" -> If no city data, use California data

Aggregate UP: Sum/average children to compute parent values
  "What is population of EU?" -> Sum population of 27 member countries

Uses:
  - Geometry data for parent_id lookups
  - conversions.json for regional groupings (EU, G20, ASEAN, etc.)
"""

from typing import Optional, Dict, List


from .runtime.geography_reference import load_conversions as load_conversions_impl
from .runtime.admin_hierarchy import (
    get_ancestors as get_ancestors_impl,
    get_children as get_children_impl,
    get_parent_loc_id as get_parent_id_impl,
)


def load_conversions():
    """Load conversions.json through the shared runtime cache."""
    return load_conversions_impl() or {}

def get_parent_id(loc_id: str) -> Optional[str]:
    """Compatibility wrapper over the shared runtime admin hierarchy helper."""
    return get_parent_id_impl(loc_id)


def get_ancestors(loc_id: str) -> List[str]:
    """Compatibility wrapper over the shared runtime admin hierarchy helper."""
    return get_ancestors_impl(loc_id)


def get_children(loc_id: str) -> List[str]:
    """Compatibility wrapper over the shared runtime admin hierarchy helper."""
    return get_children_impl(loc_id)


def get_regional_grouping(group_name: str) -> Optional[Dict]:
    """
    Get a regional grouping definition.

    Examples:
        get_regional_grouping('EU') -> {'code': 'EU', 'countries': ['AUT', 'BEL', ...]}
        get_regional_grouping('G20') -> {'code': 'G20', 'countries': ['ARG', ...]}
    """
    conv = load_conversions()
    groupings = conv.get('regional_groupings', {})

    # Direct lookup
    if group_name in groupings:
        return groupings[group_name]

    # Check aliases
    aliases = conv.get('regional_grouping_aliases', {})
    if group_name in aliases:
        canonical = aliases[group_name]
        return groupings.get(canonical)

    # Case-insensitive search
    group_lower = group_name.lower().replace(' ', '_')
    for name, data in groupings.items():
        if name.lower() == group_lower:
            return data
        if data.get('code', '').lower() == group_lower:
            return data

    return None


def clear_cache():
    """Clear all cached data."""
    global _geometry_cache
    _geometry_cache = {}


# Quick test
if __name__ == "__main__":
    print("=== Data Cascade Module Test ===\n")

    # Test parent lookup
    print("Parent lookups:")
    for loc_id in ['USA-CA-037', 'USA-CA', 'USA', 'FRA']:
        parent = get_parent_id(loc_id)
        print(f"  {loc_id} -> {parent}")

    # Test ancestors
    print("\nAncestors of USA-CA-037:")
    print(f"  {get_ancestors('USA-CA-037')}")

    # Test children
    print("\nChildren of USA (first 5):")
    children = get_children('USA')[:5]
    print(f"  {children}")

    # Test regional groupings
    print("\nRegional groupings:")
    for name in ['EU', 'G20', 'ASEAN']:
        g = get_regional_grouping(name)
        if g:
            print(f"  {name}: {len(g['countries'])} countries")

    print("\nDone!")
