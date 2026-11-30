"""
Canopy Building Fixture

This module provides fixtures for handling canopy building data in the solar potential backend.
"""

import json
import os
from typing import Dict, Any, List, Optional


def create_canopy_fixture_data() -> Dict[str, Any]:
    """
    Create fixture data for canopy building context.

    Returns:
        Dictionary containing mock canopy data for testing
    """
    return {
        "source": "openstreetmap-overpass",
        "search_radius_m": 75,
        "canopy_count": 3,
        "nearby_canopy": [
            {
                "id": "osm-node-123456",
                "name": "Oak Tree",
                "kind": "tree",
                "height_m": 15.5,
                "distance_m": 14.0,
                "bearing_degrees": 45,
                "direction_bucket": "northeast",
                "direction_group": "north",
                "canopy_pressure": 0.64,
                "centroid": {
                    "lat": 30.2672,
                    "lng": -97.7431
                },
                "geometry": {
                    "type": "Point",
                    "coordinates": [-97.7431, 30.2672]
                }
            },
            {
                "id": "osm-way-789012",
                "name": "Pine Tree",
                "kind": "tree",
                "height_m": 12.0,
                "distance_m": 21.0,
                "bearing_degrees": 135,
                "direction_bucket": "southeast",
                "direction_group": "east",
                "canopy_pressure": 0.32,
                "centroid": {
                    "lat": 30.2675,
                    "lng": -97.7428
                },
                "geometry": {
                    "type": "Point",
                    "coordinates": [-97.7428, 30.2675]
                }
            },
            {
                "id": "osm-way-345678",
                "name": "Forest Area",
                "kind": "forest",
                "height_m": 8.0,
                "distance_m": 29.0,
                "bearing_degrees": 225,
                "direction_bucket": "southwest",
                "direction_group": "south",
                "canopy_pressure": 0.18,
                "centroid": {
                    "lat": 30.2668,
                    "lng": -97.7435
                },
                "geometry": {
                    "type": "Polygon",
                    "coordinates": [[[-97.7435, 30.2668], [-97.7432, 30.2668], [-97.7432, 30.2671], [-97.7435, 30.2671], [-97.7435, 30.2668]]]
                }
            }
        ],
        "nearest_canopy": {
            "id": "osm-node-123456",
            "name": "Oak Tree",
            "kind": "tree",
            "height_m": 15.5,
            "distance_m": 14.0,
            "bearing_degrees": 45,
            "direction_bucket": "northeast",
            "direction_group": "north",
            "canopy_pressure": 0.64,
            "centroid": {
                "lat": 30.2672,
                "lng": -97.7431
            },
            "geometry": {
                "type": "Point",
                "coordinates": [-97.7431, 30.2672]
            }
        },
        "directional_pressure": {
            "north": 0.64,
            "south": 0.18,
            "east": 0.32,
            "west": 0.0
        },
        "summary": "3 nearby canopy features found. Nearest canopy is about 14 m away, with the strongest canopy pressure on the north side."
    }


def create_canopy_overpass_fixture_data() -> Dict[str, Any]:
    """
    Create fixture data for raw overpass canopy query results.

    Returns:
        Dictionary containing mock overpass API response for canopy data
    """
    return {
        "elements": [
            {
                "type": "node",
                "id": 123456,
                "lat": 30.2672,
                "lon": -97.7431,
                "tags": {
                    "natural": "tree",
                    "species": "Quercus",
                    "height": "15.5"
                },
                "center": {
                    "lat": 30.2672,
                    "lon": -97.7431
                }
            },
            {
                "type": "node",
                "id": 789012,
                "lat": 30.2675,
                "lon": -97.7428,
                "tags": {
                    "natural": "tree",
                    "species": "Pinus",
                    "height": "12.0"
                },
                "center": {
                    "lat": 30.2675,
                    "lon": -97.7428
                }
            },
            {
                "type": "way",
                "id": 345678,
                "tags": {
                    "natural": "wood",
                    "landuse": "forest"
                },
                "geometry": [
                    {"lat": 30.2668, "lon": -97.7435},
                    {"lat": 30.2668, "lon": -97.7432},
                    {"lat": 30.2671, "lon": -97.7432},
                    {"lat": 30.2671, "lon": -97.7435},
                    {"lat": 30.2668, "lon": -97.7435}
                ],
                "center": {
                    "lat": 30.2670,
                    "lon": -97.7434
                }
            }
        ]
    }


def get_canopy_fixture_path() -> str:
    """
    Get the path to the canopy fixture file.

    Returns:
        Path string to the canopy fixture
    """
    return "canopy_fixture.json"


def save_canopy_fixture_to_file(fixture_data: Dict[str, Any], filename: str = "canopy_fixture.json") -> bool:
    """
    Save canopy fixture data to a JSON file.

    Args:
        fixture_data: The canopy fixture data to save
        filename: Name of the file to save to

    Returns:
        True if successful, False otherwise

    Raises:
        TypeError: If fixture_data is not a dictionary
    """
    # Validate input data type
    if not isinstance(fixture_data, dict):
        raise TypeError("fixture_data must be a dictionary")

    try:
        # Check if we can write to the directory
        directory = os.path.dirname(filename) or '.'
        if not os.path.exists(directory):
            os.makedirs(directory)

        with open(filename, 'w') as f:
            json.dump(fixture_data, f, indent=2)
        return True
    except (IOError, OSError) as e:
        # In read-only environments, we might not be able to save
        print(f"Warning: Could not save fixture to {filename}: {e}")
        return False


def load_canopy_fixture_from_file(filename: str = "canopy_fixture.json") -> Dict[str, Any]:
    """
    Load canopy fixture data from a JSON file.

    Args:
        filename: Name of the file to load from

    Returns:
        Dictionary containing the loaded fixture data

    Raises:
        FileNotFoundError: If the file does not exist
        json.JSONDecodeError: If the file contains invalid JSON
    """
    with open(filename, 'r') as f:
        return json.load(f)


def validate_canopy_fixture_data(fixture_data: Dict[str, Any]) -> bool:
    """
    Validate that the canopy fixture data has all required fields.

    Args:
        fixture_data: The canopy fixture data to validate

    Returns:
        True if valid, False otherwise
    """
    if not isinstance(fixture_data, dict):
        return False

    required_fields = ["source", "search_radius_m", "canopy_count", "nearby_canopy", "nearest_canopy", "directional_pressure"]

    for field in required_fields:
        if field not in fixture_data:
            return False

    # Validate nearby_canopy
    if not isinstance(fixture_data["nearby_canopy"], list):
        return False

    # Validate nearest_canopy
    if not isinstance(fixture_data["nearest_canopy"], dict):
        return False

    # Validate directional_pressure
    if not isinstance(fixture_data["directional_pressure"], dict):
        return False

    return True


# Example usage
if __name__ == "__main__":
    # Create and save a canopy fixture
    fixture_data = create_canopy_fixture_data()

    # Save to file (this might fail in read-only environments)
    if save_canopy_fixture_to_file(fixture_data):
        print("Canopy fixture created successfully!")
        print(f"Fixture saved to: {get_canopy_fixture_path()}")
    else:
        print("Canopy fixture data created but could not be saved to file.")