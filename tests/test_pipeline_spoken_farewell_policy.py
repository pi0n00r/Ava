from src.tools.telephony.hangup_policy import is_spoken_farewell, normalize_hangup_policy


def test_spoken_farewell_accepts_same_reply_and_opening_marker():
    policy = normalize_hangup_policy({})
    assert is_spoken_farewell("Goodbye!", "Goodbye!", policy)
    assert is_spoken_farewell("Thanks for calling Acme. Goodbye!", "Goodbye!", policy)


def test_spoken_farewell_rejects_question_quote_and_partial_phrase():
    policy = normalize_hangup_policy({})
    assert not is_spoken_farewell("Would you like me to call back?", "Goodbye!", policy)
    assert not is_spoken_farewell("He said goodbye yesterday.", "Goodbye!", policy)
    assert not is_spoken_farewell("Take care of the account.", "Goodbye!", policy)
