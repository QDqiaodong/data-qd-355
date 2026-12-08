from tempfile import TemporaryDirectory

from calibration import CalibrationCatalog, Revision


def demo():
    with TemporaryDirectory() as directory:
        catalog = CalibrationCatalog(directory)
        audit_view = catalog.publish([Revision("bench-07", "force", "C-19", 100, 200, -120)])
        corrected_view = catalog.publish([Revision("bench-07", "force", "C-19", 100, 140, -95)])
        catalog = CalibrationCatalog(directory)
        original = catalog.resolve("bench-07", "force", 155, view=audit_view)
        corrected = catalog.resolve("bench-07", "force", 120, view=corrected_view)
        no_match = catalog.resolve("bench-07", "force", 155)
        assert original.revision.adjustment_ppm == -120
        assert corrected.revision.adjustment_ppm == -95
        assert no_match is None
        print(f"audit measurement=155 view={original.sequence} adjustment_ppm={original.revision.adjustment_ppm}")
        print(f"corrected measurement=120 view={corrected.sequence} adjustment_ppm={corrected.revision.adjustment_ppm}")
        print(f"current measurement=155 calibration={no_match}")


if __name__ == "__main__":
    demo()
