from streaming_lab.events import admin


def test_creating_an_existing_topic_is_not_an_error(env):
    """`make init` can be run a second time."""
    admin.create_topic(env.cfg)
