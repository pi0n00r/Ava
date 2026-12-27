from src.tools.mcp_tool import MCPTool, MCPToolBehavior


def tool():
    return MCPTool(exposed_name="lookup", server_id="local", mcp_tool_name="lookup",
                   description="", input_schema=None, manager=None,
                   behavior=MCPToolBehavior(speech_field="message"))


def test_one_json_block_beside_plain_text_supplies_speech_field():
    result = {"content": [{"type": "text", "text": "Lookup complete."},
                          {"type": "text", "text": '{"message":"Ready"}'}]}
    assert tool()._build_speech_message(result) == "Ready"


def test_split_json_document_supplies_its_top_level_field():
    result = {"content": [{"type": "text", "text": '{"message":'},
                          {"type": "text", "text": '"Ready"}'}]}
    assert tool()._build_speech_message(result) == "Ready"


def test_multiple_json_items_do_not_select_one_field():
    result = {"content": [{"type": "text", "text": '{"message":"First"}'},
                          {"type": "text", "text": '{"message":"Second"}'}]}
    assert tool()._build_speech_message(result) != "First"


def test_structured_content_is_preferred_over_plain_text():
    result = {"structuredContent": {"message": "Structured"},
              "content": [{"type": "text", "text": "Plain text"}]}
    assert tool()._build_speech_message(result) == "Structured"


def test_broken_json_fragment_does_not_select_another_block():
    result = {"content": [{"type": "text", "text": '{"nested":'},
                          {"type": "text", "text": '{"message":"Wrong"}'}]}
    assert tool()._build_speech_message(result) != "Wrong"


def test_existing_numeric_speech_field_remains_speakable():
    assert tool()._build_speech_message({"structuredContent": {"message": 42}}) == "42"
