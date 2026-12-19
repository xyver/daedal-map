from mapmover.runtime.install_catalog import project


def test_install_catalog_requires_complete_current_permitted_downloads():
    pack = dict(pack_id="new_pack", pack_version="1.2.0", build_id="abc",
                material_policy={"resolution_status":"resolved", "surface_access":{"download":True}})
    catalog = {"packs":[pack, {"pack_id":"remote"}, dict(pack, pack_id="denied", material_policy={})],
               "sources":[{"pack_id":"new_pack", "source_id":"annual"}]}
    release = dict(version="1.2.0", build_id="abc",
                   files=[dict(archive_path="data/a", bytes=42, sha256="f"*64)],
                   bundles=[dict(id="full", members=[dict(name="a", archive_path="data/a", crc32="11223344")])])
    def read(key):
        assert key == "packs/new_pack/download.json"
        return {"direct_release":release}
    assert project(catalog, read)["releases"][0]["sources"] == catalog["sources"]
    release.pop("bundles")
    assert project(catalog, read)["releases"][0]["bundles"] == []
    release["files"].append(dict(archive_path="data/evidence/b", bytes=1, sha256="d"*64))
    assert not project(catalog, read)["releases"]
    release["files"].pop()
    release["build_id"] = "old"
    assert not project(catalog, read)["releases"]
