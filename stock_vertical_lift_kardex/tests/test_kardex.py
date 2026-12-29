# Copyright 2026 Therp BV (https://therp.nl)
# License AGPL-3.0 or later (https://www.gnu.org/licenses/agpl).

from unittest.mock import Mock, patch

from odoo.exceptions import UserError
from odoo.tests import TransactionCase


class TestKardex(TransactionCase):
    @classmethod
    def setUpClass(cls):
        super().setUpClass()
        location_model = cls.env["stock.location"]
        lift = location_model.create(
            {
                "name": "Test vertical lift",
                "location_id": cls.env.ref("stock.stock_location_stock").id,
                "usage": "internal",
                "vertical_lift_location": True,
            }
        )
        shuttle_location = location_model.create(
            {"name": "Test shuttle", "location_id": lift.id, "usage": "internal"}
        )
        cls.shuttle = cls.env["vertical.lift.shuttle"].create(
            {
                "name": "Kardex é",
                "location_id": shuttle_location.id,
                "hardware": "kardex",
                "mode": "pick",
            }
        )
        tray_type = cls.env["stock.location.tray.type"].create(
            {
                "name": "Test tray",
                "code": "KT",
                "rows": 2,
                "cols": 2,
                "width": 400,
                "depth": 200,
            }
        )
        cls.tray = location_model.create(
            {
                "name": "Tray 12",
                "location_id": shuttle_location.id,
                "usage": "internal",
                "tray_type_id": tray_type.id,
                "level": "12",
            }
        )
        cls.cell = cls.tray.child_ids.filtered(
            lambda cell: cell.posx == 1 and cell.posy == 1
        )
        cls.cell.ensure_one()

    def test_fetch_payload(self):
        for mode, code in [("pick", b"1"), ("put", b"2"), ("inventory", b"5")]:
            with self.subTest(mode=mode):
                self.shuttle.mode = mode
                payload = self.tray._hardware_vertical_lift_fetch_tray_payload(
                    self.cell
                )
                parts = payload.split(b"|")
                self.assertEqual(parts[0], code)
                self.assertTrue(parts[1])
                self.assertEqual(
                    parts[2:7], [b"Kardex \xe9-1", b"12", b"0", b"100", b"50"]
                )
                self.assertTrue(payload.endswith(b"|\r\n"))
        parts = self.tray._hardware_vertical_lift_fetch_tray_payload().split(b"|")
        self.assertEqual(parts[5:7], [b"", b""])

    def test_release_payload_and_command_log(self):
        payload = self.shuttle._hardware_vertical_lift_release_tray_payload()
        parts = payload.split(b"|")
        self.assertEqual(parts[0], b"1")
        self.assertEqual(parts[2:7], [b"Kardex \xe9-1", b"0", b"0", b"0", b"0"])
        conn = Mock()
        conn.send.return_value = len(payload)
        with patch.object(
            type(self.shuttle), "_hardware_get_server_connection", return_value=conn
        ):
            self.shuttle._hardware_send_message(payload)
        conn.send.assert_called_once_with(payload)
        conn.close.assert_called_once_with()
        command = self.env["vertical.lift.command"].search(
            [("name", "=", parts[1].decode()), ("shuttle_id", "=", self.shuttle.id)]
        )
        command.ensure_one()
        self.assertEqual(command.command, payload.decode("iso-8859-1"))
        with patch.object(type(self.shuttle), "_send_notification_refresh") as refresh:
            answer = f"0|{command.name}|Kardex é-1|"
            self.assertEqual(command.record_answer(answer), command)
            self.assertEqual(command.answer, answer)
            refresh.assert_called_once_with(True)

    def test_missing_level_and_dimensions(self):
        self.tray.level = False
        with self.assertRaises(UserError):
            self.tray._hardware_vertical_lift_fetch_tray_payload(self.cell)
        self.tray.level = "12"
        self.tray.tray_type_id.write({"width": 0, "depth": 0})
        with self.assertRaises(UserError):
            self.tray._hardware_vertical_lift_fetch_tray_payload(self.cell)

    def test_response_status(self):
        command = self.env["vertical.lift.command"].create(
            {"shuttle_id": self.shuttle.id, "command": "test"}
        )
        for answer, expected in [
            ("0|key|", True),
            ("5|key|", False),
            ("101|key|", False),
            ("201|key|", True),
            ("301|key|", False),
            ("501|key|", False),
            ("1000|key|", False),
            ("invalid|key|", False),
            (False, False),
        ]:
            with self.subTest(answer=answer):
                command.write({"answer": answer, "error": False})
                self.assertEqual(self.shuttle._check_server_response(command), expected)
                if not expected:
                    self.assertTrue(command.error)

    def test_simulation_uses_base_driver(self):
        self.shuttle.hardware = "simulation"
        payload = self.shuttle._hardware_vertical_lift_release_tray_payload()
        self.assertEqual(payload, self.env._("Releasing tray").encode("utf-8"))
        command = self.env["vertical.lift.command"].create(
            {"shuttle_id": self.shuttle.id, "command": "simulation"}
        )
        self.assertTrue(self.shuttle._check_server_response(command))
