"""Chaos injectors for the Phase 2 attack suite.

Designed to be imported by external evals (data-agent Phase 2 uses these as eval
ground truth), so injectors are pure functions over event lists and each returns
an InjectionManifest describing exactly what was injected.
"""
