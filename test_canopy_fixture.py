import unittest
import json
import os
import tempfile
from canopy_fixture import (
    create_canopy_fixture_data,
    create_canopy_overpass_fixture_data,
    save_canopy_fixture_to_file,
    load_canopy_fixture_from_file,
    get_canopy_fixture_path
)

class CanopyFixtureTests(unittest.TestCase):

    def test_create_canopy_fixture_data(self):
        """Test that we can create canopy fixture data"""
        fixture_data = create_canopy_fixture_data()

        # Check basic structure
        self.assertIn("source", fixture_data)
        self.assertIn("search_radius_m", fixture_data)
        self.assertIn("canopy_count", fixture_data)
        self.assertIn("nearby_canopy", fixture_data)
        self.assertIn("nearest_canopy", fixture_data)
        self.assertIn("directional_pressure", fixture_data)
        self.assertIn("summary", fixture_data)

        # Check that we have the expected number of canopy features
        self.assertEqual(fixture_data["canopy_count"], 3)
        self.assertEqual(len(fixture_data["nearby_canopy"]), 3)

    def test_create_canopy_overpass_fixture_data(self):
        """Test that we can create overpass canopy fixture data"""
        fixture_data = create_canopy_overpass_fixture_data()

        # Check basic structure
        self.assertIn("elements", fixture_data)
        self.assertEqual(len(fixture_data["elements"]), 3)

        # Check element types
        elements = fixture_data["elements"]
        self.assertEqual(elements[0]["type"], "node")
        self.assertEqual(elements[1]["type"], "node")
        self.assertEqual(elements[2]["type"], "way")

    def test_save_and_load_fixture(self):
        """Test saving and loading fixture data"""
        # Create fixture data
        original_data = create_canopy_fixture_data()

        # Use a temporary file to avoid read-only filesystem issues
        with tempfile.NamedTemporaryFile(mode='w', suffix='.json', delete=False) as tmp_file:
            filename = tmp_file.name

        try:
            # Save to file
            save_canopy_fixture_to_file(original_data, filename)

            # Load from file
            loaded_data = load_canopy_fixture_from_file(filename)

            # Check that data matches
            self.assertEqual(original_data, loaded_data)
        finally:
            # Clean up
            if os.path.exists(filename):
                os.remove(filename)

    def test_fixture_path(self):
        """Test getting the fixture path"""
        path = get_canopy_fixture_path()
        self.assertIsInstance(path, str)
        self.assertTrue(path.endswith(".json"))

    def test_load_fixture_with_missing_file(self):
        """Test loading fixture data when file doesn't exist"""
        # Test with a non-existent file
        with self.assertRaises(FileNotFoundError):
            load_canopy_fixture_from_file("non_existent_file.json")

    def test_load_fixture_with_invalid_json(self):
        """Test loading fixture data with invalid JSON"""
        # Create a temporary file with invalid JSON
        with tempfile.NamedTemporaryFile(mode='w', suffix='.json', delete=False) as tmp_file:
            tmp_file.write('{"invalid": json}')
            filename = tmp_file.name

        try:
            with self.assertRaises(json.JSONDecodeError):
                load_canopy_fixture_from_file(filename)
        finally:
            # Clean up
            if os.path.exists(filename):
                os.remove(filename)

    def test_save_fixture_with_invalid_data(self):
        """Test saving fixture data with invalid data"""
        # Test with None data
        with self.assertRaises(TypeError):
            save_canopy_fixture_to_file(None)

if __name__ == '__main__':
    unittest.main()