import io
import threading
import unittest
from contextlib import redirect_stdout
from unittest.mock import Mock, call, patch

from src.group_comm import GroupComm
from src.user_node import create_user_node


class GroupCommOverlayTests(unittest.TestCase):
    def test_overlay_returns_a_copy_of_current_members(self):
        comm = GroupComm()
        members = [{"id": "node-1", "ip": "127.0.0.1", "udp_port": 5007}]
        comm._groups[1] = {
            "members": members,
            "members_lock": threading.Lock(),
        }

        overlay = comm.overlay(1)
        overlay[0]["id"] = "changed"
        overlay.append({"id": "node-2"})

        self.assertEqual(members, [
            {"id": "node-1", "ip": "127.0.0.1", "udp_port": 5007}
        ])


class UserNodeCommandTests(unittest.TestCase):
    def test_commands_show_help_overlay_send_and_depart(self):
        comm = Mock(spec=GroupComm)
        comm.join.return_value = 1
        comm.overlay.return_value = [
            {"id": "node-1", "ip": "127.0.0.1", "udp_port": 5007}
        ]
        user_input = [
            "test-group",
            "help",
            "overlay",
            "insert inline message",
            "insert",
            "prompted message",
            "legacy message",
            "depart",
        ]
        output = io.StringIO()

        with (
            patch("src.user_node.GroupComm", return_value=comm),
            patch("src.user_node.threading.Thread") as thread,
            patch("builtins.input", side_effect=user_input),
            redirect_stdout(output),
        ):
            create_user_node()

        thread.return_value.start.assert_called_once()
        comm.join.assert_called_once_with("test-group")
        comm.overlay.assert_called_once_with(1)
        self.assertEqual(
            comm.send.call_args_list,
            [
                call(1, "inline message"),
                call(1, "prompted message"),
                call(1, "legacy message"),
            ],
        )
        comm.leave.assert_called_once_with(1)
        self.assertIn("insert [message]", output.getvalue())
        self.assertIn("node-1 - 127.0.0.1:5007", output.getvalue())

    def test_quit_alias_still_leaves_the_group(self):
        comm = Mock(spec=GroupComm)
        comm.join.return_value = 1

        with (
            patch("src.user_node.GroupComm", return_value=comm),
            patch("src.user_node.threading.Thread"),
            patch("builtins.input", side_effect=["test-group", "/quit"]),
            redirect_stdout(io.StringIO()),
        ):
            create_user_node()

        comm.leave.assert_called_once_with(1)


if __name__ == "__main__":
    unittest.main()
