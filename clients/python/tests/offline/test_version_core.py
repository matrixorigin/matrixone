#!/usr/bin/env python3

# Copyright 2021 - 2022 Matrix Origin
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#      http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""
MatrixOne Python SDK - Version Management Core Tests

Test suite for the version management framework core functionality
(without external dependencies).
"""

import asyncio
import inspect
import os
import sys
import unittest
from types import SimpleNamespace

# Add the matrixone package to the path
sys.path.insert(0, os.path.join(os.path.dirname(__file__), 'matrixone'))

# Import only the version management module
from matrixone.version import (
    VersionManager,
    VersionInfo,
    FeatureRequirement,
    VersionComparison,
    requires_version,
    VersionError,
)


class TestVersionParsing(unittest.TestCase):
    """Test version parsing functionality"""

    def setUp(self):
        self.version_manager = VersionManager()

    def test_valid_version_parsing(self):
        """Test parsing valid version strings"""
        test_cases = [
            ("3.0.1", VersionInfo(3, 0, 1)),
            ("1.0.0", VersionInfo(1, 0, 0)),
            ("10.25.100", VersionInfo(10, 25, 100)),
            ("0.0.1", VersionInfo(0, 0, 1)),
        ]

        for version_str, expected in test_cases:
            with self.subTest(version=version_str):
                result = self.version_manager.parse_version(version_str)
                self.assertEqual(result.major, expected.major)
                self.assertEqual(result.minor, expected.minor)
                self.assertEqual(result.patch, expected.patch)

    def test_invalid_version_parsing(self):
        """Test parsing invalid version strings"""
        invalid_versions = [
            "3.0",  # Missing patch
            "3.0.1.2",  # Too many components
            "3.0.a",  # Non-numeric component
            "3.0.1-beta",  # Pre-release suffix
            "",  # Empty string
            "invalid",  # Completely invalid
        ]

        for invalid_version in invalid_versions:
            with self.subTest(version=invalid_version):
                with self.assertRaises(ValueError):
                    self.version_manager.parse_version(invalid_version)

    def test_version_string_representation(self):
        """Test version string representation"""
        version = VersionInfo(3, 0, 1)
        self.assertEqual(str(version), "3.0.1")


class TestVersionComparison(unittest.TestCase):
    """Test version comparison functionality"""

    def setUp(self):
        self.version_manager = VersionManager()

    def test_version_comparisons(self):
        """Test various version comparisons"""
        test_cases = [
            # (version1, version2, expected_result)
            ("3.0.2", "3.0.1", VersionComparison.GREATER),
            ("3.0.1", "3.0.2", VersionComparison.LESS),
            ("3.0.1", "3.0.1", VersionComparison.EQUAL),
            ("2.1.19", "3.0.9", VersionComparison.LESS),
            ("3.0.9", "2.1.19", VersionComparison.GREATER),
            ("1.0.0", "2.0.0", VersionComparison.LESS),
            ("2.0.0", "1.9.9", VersionComparison.GREATER),
        ]

        for v1, v2, expected in test_cases:
            with self.subTest(v1=v1, v2=v2):
                result = self.version_manager.compare_versions(v1, v2)
                self.assertEqual(result, expected)

    def test_version_compatibility_checks(self):
        """Test version compatibility checking"""
        self.version_manager.set_backend_version("3.0.1")

        # Test >= operator
        self.assertTrue(self.version_manager.is_version_compatible("3.0.0", operator=">="))
        self.assertTrue(self.version_manager.is_version_compatible("3.0.1", operator=">="))
        self.assertFalse(self.version_manager.is_version_compatible("3.0.2", operator=">="))

        # Test > operator
        self.assertTrue(self.version_manager.is_version_compatible("3.0.0", operator=">"))
        self.assertFalse(self.version_manager.is_version_compatible("3.0.1", operator=">"))
        self.assertFalse(self.version_manager.is_version_compatible("3.0.2", operator=">"))

        # Test <= operator
        self.assertFalse(self.version_manager.is_version_compatible("3.0.0", operator="<="))
        self.assertTrue(self.version_manager.is_version_compatible("3.0.1", operator="<="))
        self.assertTrue(self.version_manager.is_version_compatible("3.0.2", operator="<="))

        # Test < operator
        self.assertFalse(self.version_manager.is_version_compatible("3.0.0", operator="<"))
        self.assertFalse(self.version_manager.is_version_compatible("3.0.1", operator="<"))
        self.assertTrue(self.version_manager.is_version_compatible("3.0.2", operator="<"))

        # Test == operator
        self.assertFalse(self.version_manager.is_version_compatible("3.0.0", operator="=="))
        self.assertTrue(self.version_manager.is_version_compatible("3.0.1", operator="=="))
        self.assertFalse(self.version_manager.is_version_compatible("3.0.2", operator="=="))

        # Test != operator
        self.assertTrue(self.version_manager.is_version_compatible("3.0.0", operator="!="))
        self.assertFalse(self.version_manager.is_version_compatible("3.0.1", operator="!="))
        self.assertTrue(self.version_manager.is_version_compatible("3.0.2", operator="!="))


class TestFeatureRequirements(unittest.TestCase):
    """Test feature requirement functionality"""

    def setUp(self):
        self.version_manager = VersionManager()

    def test_feature_registration_and_availability(self):
        """Test feature registration and availability checking"""
        # Register a feature requirement
        feature = FeatureRequirement(
            feature_name="test_feature",
            min_version=VersionInfo(3, 0, 0),
            max_version=VersionInfo(3, 5, 0),
            description="Test feature",
            alternative="Use alternative_feature instead",
        )
        self.version_manager.register_feature_requirement(feature)

        # Test with compatible version
        self.version_manager.set_backend_version("3.1.0")
        self.assertTrue(self.version_manager.is_feature_available("test_feature"))

        # Test with version too low
        self.version_manager.set_backend_version("2.9.0")
        self.assertFalse(self.version_manager.is_feature_available("test_feature"))

        # Test with version too high
        self.version_manager.set_backend_version("3.6.0")
        self.assertFalse(self.version_manager.is_feature_available("test_feature"))

    def test_feature_info_retrieval(self):
        """Test feature information retrieval"""
        feature = FeatureRequirement(
            feature_name="info_test",
            min_version=VersionInfo(2, 0, 0),
            description="Information test feature",
            alternative="Alternative approach",
        )
        self.version_manager.register_feature_requirement(feature)

        retrieved = self.version_manager.get_feature_info("info_test")
        self.assertIsNotNone(retrieved)
        self.assertEqual(retrieved.feature_name, "info_test")
        self.assertEqual(retrieved.description, "Information test feature")
        self.assertEqual(retrieved.alternative, "Alternative approach")

        # Test non-existent feature
        self.assertIsNone(self.version_manager.get_feature_info("non_existent"))

    def test_version_hints(self):
        """Test version hint generation"""
        self.version_manager.register_feature_requirement(
            FeatureRequirement(
                feature_name="hint_test",
                min_version=VersionInfo(3, 0, 0),
                description="Hint test feature",
                alternative="Use hint_alternative",
            )
        )

        # Test with version too low
        self.version_manager.set_backend_version("2.5.0")
        hint = self.version_manager.get_version_hint("hint_test", "Test context")

        self.assertIn("3.0.0", hint)
        self.assertIn("2.5.0", hint)
        self.assertIn("hint_alternative", hint)
        self.assertIn("Test context", hint)


class TestPublicVersionError(unittest.TestCase):
    def test_imports_share_one_exception(self):
        from matrixone import MatrixOneError, VersionError as public_error
        from matrixone.exceptions import VersionError as canonical_error
        from matrixone.version import MatrixOneError as legacy_base

        self.assertIs(legacy_base, MatrixOneError)
        self.assertIs(public_error, canonical_error)
        self.assertIs(VersionError, public_error)

    def test_rejected_sync_and_async_calls_raise_public_exception(self):
        from matrixone import VersionError as public_error

        class Client:
            _version_manager = VersionManager()

            @requires_version(min_version="2.0.0")
            def sync(self):
                raise AssertionError("Version-gated method must not run")

            @requires_version(min_version="2.0.0")
            async def async_call(self):
                raise AssertionError("Version-gated method must not run")

        client = Client()
        client._version_manager.set_backend_version("1.0.0")
        for invoke in (client.sync, lambda: asyncio.run(client.async_call())):
            with self.subTest(invoke=invoke), self.assertRaisesRegex(public_error, r"2[.]0[.]0 or higher"):
                invoke()

    def test_maximum_hint_covers_inclusive_maximum(self):
        class Client:
            _version_manager = VersionManager()

            @requires_version(max_version="3.2.0")
            def guarded(self):
                return "allowed"

        client = Client()
        client._version_manager.set_backend_version("3.2.0")
        self.assertEqual(client.guarded(), "allowed")

        client._version_manager.set_backend_version("3.2.1")
        with self.assertRaisesRegex(VersionError, r"3[.]2[.]0 or lower, but current version is 3[.]2[.]1"):
            client.guarded()


class TestVersionDecorator(unittest.TestCase):
    """Test version checking decorator"""

    def test_successful_version_check(self):
        """Test successful version check"""

        class TestClass:
            def __init__(self):
                # Set global version manager
                from matrixone.version import _version_manager

                _version_manager.set_backend_version("3.0.0")

            @requires_version(min_version="2.0.0", feature_name="test_feature", description="Test feature")
            def test_method(self):
                return "success"

        obj = TestClass()
        result = obj.test_method()
        self.assertEqual(result, "success")

    def test_failed_version_check(self):
        """Test failed version check"""

        class TestClass:
            def __init__(self):
                # Set global version manager
                from matrixone.version import _version_manager

                _version_manager.set_backend_version("1.0.0")

            @requires_version(
                min_version="2.0.0",
                feature_name="test_feature",
                description="Test feature",
                alternative="Use alternative method",
            )
            def test_method(self):
                return "success"

        obj = TestClass()
        with self.assertRaises(VersionError):
            obj.test_method()

    def test_version_range_check(self):
        """Test version range checking"""

        class TestClass:
            def __init__(self, version):
                # Set global version manager
                from matrixone.version import _version_manager

                _version_manager.set_backend_version(version)

            @requires_version(
                min_version="2.0.0",
                max_version="2.9.9",
                feature_name="legacy_feature",
                description="Legacy feature",
            )
            def legacy_method(self):
                return "legacy success"

        # Test within range
        obj = TestClass("2.5.0")
        result = obj.legacy_method()
        self.assertEqual(result, "legacy success")

        # Test below range
        obj = TestClass("1.9.0")
        with self.assertRaises(VersionError):
            obj.legacy_method()

        # Test above range
        obj = TestClass("3.0.0")
        with self.assertRaises(VersionError):
            obj.legacy_method()


class TestAsyncVersionDecorator(unittest.IsolatedAsyncioTestCase):
    """The version gate must preserve native coroutine behavior."""

    @staticmethod
    def owner(version="1.0.0", nested=False):
        manager = VersionManager()
        manager.set_backend_version(version)
        if nested:
            return SimpleNamespace(client=SimpleNamespace(_version_manager=manager))
        return SimpleNamespace(_version_manager=manager)

    def test_public_async_manager_methods_remain_coroutine_functions(self):
        from matrixone.clone import AsyncCloneManager
        from matrixone.pitr import AsyncPitrManager
        from matrixone.snapshot import AsyncSnapshotManager

        for method in (
            AsyncSnapshotManager.create,
            AsyncCloneManager.clone_database,
            AsyncPitrManager.create_cluster_pitr,
        ):
            with self.subTest(method=method.__qualname__):
                self.assertTrue(inspect.iscoroutinefunction(method))

    async def test_warning_mode_is_awaitable_and_skips_the_body(self):
        calls = []

        @requires_version(min_version="2.0.0", feature_name="async_warning_mode", raise_error=False)
        async def operation(owner):
            calls.append(owner)
            return "executed"

        self.assertTrue(inspect.iscoroutinefunction(operation))
        self.assertIsNone(await operation(self.owner()))
        self.assertEqual(calls, [])

    async def test_version_error_is_collected_by_gather_for_direct_and_nested_managers(self):
        for nested in (False, True):
            peer_started = asyncio.Event()

            @requires_version(
                min_version="2.0.0",
                feature_name=f"async_gather_{nested}",
            )
            async def operation(owner):
                return "executed"

            async def peer():
                peer_started.set()
                return "peer"

            results = await asyncio.gather(
                operation(self.owner(nested=nested)),
                peer(),
                return_exceptions=True,
            )

            self.assertIsInstance(results[0], VersionError)
            self.assertEqual(results[1], "peer")
            self.assertTrue(peer_started.is_set())

    async def test_async_metadata_and_body_exceptions_are_preserved(self):
        @requires_version(min_version="2.0.0", feature_name="async_body_error")
        async def operation(owner):
            """decorated coroutine"""
            raise RuntimeError("body failed")

        self.assertEqual(operation.__name__, "operation")
        self.assertEqual(operation.__doc__, "decorated coroutine")
        self.assertEqual(operation._version_requirement["min_version"], "2.0.0")

        results = await asyncio.gather(
            operation(self.owner(version="3.0.0")),
            return_exceptions=True,
        )
        self.assertIsInstance(results[0], RuntimeError)

    def test_synchronous_functions_remain_synchronous(self):
        @requires_version(min_version="2.0.0", feature_name="sync_control")
        def operation(owner):
            return "executed"

        self.assertFalse(inspect.iscoroutinefunction(operation))
        self.assertEqual(operation(self.owner(version="3.0.0")), "executed")
        with self.assertRaises(VersionError):
            operation(self.owner())


def run_tests():
    """Run all tests"""
    # Create test suite
    test_suite = unittest.TestSuite()

    # Add test classes
    test_classes = [
        TestVersionParsing,
        TestVersionComparison,
        TestFeatureRequirements,
        TestPublicVersionError,
        TestVersionDecorator,
        TestAsyncVersionDecorator,
    ]

    for test_class in test_classes:
        tests = unittest.TestLoader().loadTestsFromTestCase(test_class)
        test_suite.addTests(tests)

    # Run tests
    runner = unittest.TextTestRunner(verbosity=2)
    result = runner.run(test_suite)

    return result.wasSuccessful()


if __name__ == "__main__":
    print("MatrixOne Python SDK - Version Management Core Test Suite")
    print("=" * 60)

    success = run_tests()

    if success:
        print("\n✓ All tests passed!")
    else:
        print("\n✗ Some tests failed!")
        sys.exit(1)
