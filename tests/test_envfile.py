import stat

from envfile import mask_secret, read_env_map, remove_env_keys, upsert_env


def test_mask_secret():
    assert mask_secret("") == "not set"
    assert mask_secret("ab") == "set"
    assert mask_secret("secret-token") == "set (…oken)"


def test_upsert_creates_env_with_0600(tmp_path):
    path = tmp_path / ".env"
    upsert_env(path, {"DISCORD_TOKEN": "abc", "OWNER_UID": "1"})
    assert path.read_text(encoding="utf-8") == "DISCORD_TOKEN=abc\nOWNER_UID=1\n"
    assert stat.S_IMODE(path.stat().st_mode) == 0o600
    assert read_env_map(path) == {"DISCORD_TOKEN": "abc", "OWNER_UID": "1"}


def test_upsert_preserves_comments_and_other_keys(tmp_path):
    path = tmp_path / ".env"
    path.write_text(
        "# keep me\nDISCORD_TOKEN=old\nGUILD_ID=9\n# trailing\n",
        encoding="utf-8",
    )
    upsert_env(path, {"DISCORD_TOKEN": "new", "OWNER_UID": "2"})
    text = path.read_text(encoding="utf-8")
    assert text == (
        "# keep me\nDISCORD_TOKEN=new\nGUILD_ID=9\n# trailing\nOWNER_UID=2\n"
    )
    assert read_env_map(path)["DISCORD_TOKEN"] == "new"
    assert read_env_map(path)["GUILD_ID"] == "9"
    assert read_env_map(path)["OWNER_UID"] == "2"


def test_upsert_empty_updates_is_noop(tmp_path):
    path = tmp_path / ".env"
    path.write_text("A=1\n", encoding="utf-8")
    before = path.read_text(encoding="utf-8")
    upsert_env(path, {})
    assert path.read_text(encoding="utf-8") == before


def test_read_env_map_missing_file(tmp_path):
    assert read_env_map(tmp_path / "missing.env") == {}


def test_remove_env_keys_preserves_others(tmp_path):
    path = tmp_path / ".env"
    path.write_text(
        "# keep\nOTHER_KEY=old\nDISCORD_TOKEN=tok\n",
        encoding="utf-8",
    )
    remove_env_keys(path, {"OTHER_KEY"})
    assert path.read_text(encoding="utf-8") == "# keep\nDISCORD_TOKEN=tok\n"
    assert stat.S_IMODE(path.stat().st_mode) == 0o600
