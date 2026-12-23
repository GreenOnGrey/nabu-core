-- FTR.NAB.CMN-0008 R13: built-in mappings of Python modules to their PyPI
-- packages for modules whose import name differs from the package name or
-- that are commonly requested as imports (xlsb/calamine/scipy).
-- +goose Up
INSERT INTO package_aliases (ecosystem, name, package_ecosystem, package_name, builtin) VALUES
    ('python-module', 'python_calamine', 'pypi', 'python-calamine', true),
    ('python-module', 'pyxlsb', 'pypi', 'pyxlsb', true),
    ('python-module', 'scipy', 'pypi', 'scipy', true)
ON CONFLICT (ecosystem, name) DO NOTHING;

-- Let MarkAdded at API start mark these packages as added when the profile
-- manifest already contains them (existing signals become mapped rows).
INSERT INTO package_status (package_ecosystem, package_name, status)
SELECT DISTINCT package_ecosystem, package_name, 'new'
FROM package_aliases
WHERE builtin AND ecosystem = 'python-module' AND name IN ('python_calamine', 'pyxlsb', 'scipy')
ON CONFLICT (package_ecosystem, package_name) DO NOTHING;

-- +goose Down
DELETE FROM package_aliases
WHERE builtin AND ecosystem = 'python-module' AND name IN ('python_calamine', 'pyxlsb', 'scipy');
