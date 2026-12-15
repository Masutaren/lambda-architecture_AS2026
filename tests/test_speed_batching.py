"""
Pruebas de la mejora de micro-lotes en la Speed Layer
(streaming/anomaly_detector.py).

No requieren Kafka, PostgreSQL ni MLflow: usan datos sintéticos,
un modelo falso y una conexión falsa.

Ejecución, desde la raíz del repositorio:
    .\\venv\\Scripts\\python.exe -m unittest tests.test_speed_batching -v
"""
import os
import sys
import unittest
from unittest import mock

import numpy as np
from sklearn.ensemble import IsolationForest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from streaming.anomaly_detector import (  # noqa: E402
    DatabaseManager,
    build_windows,
    evaluate_batch,
)

WS = 3  # ventana pequeña para poder calcular el resultado esperado a mano


def msg(patient, value, ts):
    return {"patient_id": patient, "ecg_value": value, "timestamp": ts}


# Dos pacientes intercalados, en el orden en que llegarían por Kafka.
STREAM = [
    msg("A", 1.0, "t1"),
    msg("B", 10.0, "t2"),
    msg("A", 2.0, "t3"),
    msg("B", 20.0, "t4"),
    msg("A", 3.0, "t5"),   # ventana de A llena: [1, 2, 3]
    msg("B", 30.0, "t6"),  # ventana de B llena: [10, 20, 30]
    msg("A", 4.0, "t7"),   # A desliza: [2, 3, 4]
    msg("B", 40.0, "t8"),  # B desliza: [20, 30, 40]
    msg("A", 5.0, "t9"),   # A desliza: [3, 4, 5]
]

# Resultado esperado calculado a mano: una entrada por mensaje con ventana llena.
EXPECTED_META = [
    ("A", "t5", 3.0),
    ("B", "t6", 30.0),
    ("A", "t7", 4.0),
    ("B", "t8", 40.0),
    ("A", "t9", 5.0),
]
EXPECTED_WINDOWS = [
    [1.0, 2.0, 3.0],
    [10.0, 20.0, 30.0],
    [2.0, 3.0, 4.0],
    [20.0, 30.0, 40.0],
    [3.0, 4.0, 5.0],
]


class FakeModel:
    """Marca como anomalía (-1) toda ventana cuya suma sea mayor que 50.
    Registra la forma de cada llamada a predict."""

    def __init__(self):
        self.calls = []

    def predict(self, X):
        X = np.asarray(X)
        self.calls.append(X.shape)
        return np.where(X.sum(axis=1) > 50, -1, 1)


def split(seq, size):
    return [seq[i:i + size] for i in range(0, len(seq), size)]


class TestBuildWindows(unittest.TestCase):

    def test_un_solo_lote_coincide_con_lo_esperado(self):
        meta, windows = build_windows(STREAM, {}, window_size=WS)
        self.assertEqual(meta, EXPECTED_META)
        self.assertEqual(windows, EXPECTED_WINDOWS)

    def test_resultado_independiente_del_tamano_de_lote(self):
        # Tamaño 1 equivale al procesamiento mensaje por mensaje.
        for size in (1, 2, 4, 5, len(STREAM)):
            with self.subTest(tamano_lote=size):
                buffers = {}
                meta, windows = [], []
                for chunk in split(STREAM, size):
                    m, w = build_windows(chunk, buffers, window_size=WS)
                    meta.extend(m)
                    windows.extend(w)
                self.assertEqual(meta, EXPECTED_META)
                self.assertEqual(windows, EXPECTED_WINDOWS)

    def test_ventanas_son_copias_del_instante(self):
        # Una ventana ya devuelta no debe cambiar cuando llegan más mensajes.
        buffers = {}
        _, first = build_windows(STREAM[:5], buffers, window_size=WS)
        build_windows(STREAM[5:], buffers, window_size=WS)
        self.assertEqual(first, [[1.0, 2.0, 3.0]])

    def test_lote_sin_ventanas_llenas(self):
        meta, windows = build_windows(STREAM[:2], {}, window_size=WS)
        self.assertEqual((meta, windows), ([], []))


class TestEvaluateBatch(unittest.TestCase):

    def test_una_sola_llamada_al_modelo_por_lote(self):
        model = FakeModel()
        rows = evaluate_batch(model, EXPECTED_META, EXPECTED_WINDOWS)
        self.assertEqual(model.calls, [(5, WS)])
        # Sumas: 6, 60, 9, 90, 12 -> anomalía si > 50
        self.assertEqual(rows, [
            ("A", "t5", 3.0, False),
            ("B", "t6", 30.0, True),
            ("A", "t7", 4.0, False),
            ("B", "t8", 40.0, True),
            ("A", "t9", 5.0, False),
        ])
        self.assertTrue(all(isinstance(r[3], bool) for r in rows))

    def test_lote_vacio_no_llama_al_modelo(self):
        model = FakeModel()
        self.assertEqual(evaluate_batch(model, [], []), [])
        self.assertEqual(model.calls, [])

    def test_isolation_forest_lote_igual_a_individual(self):
        # Supuesto de la mejora: predecir k ventanas juntas da el mismo
        # resultado que predecirlas una por una.
        rng = np.random.default_rng(0)
        train = rng.normal(size=(500, 100))
        model = IsolationForest(contamination=0.05, random_state=42).fit(train)
        X = np.vstack([rng.normal(size=(150, 100)), rng.normal(5, 1, size=(50, 100))])
        individual = np.array([model.predict(x.reshape(1, -1))[0] for x in X])
        np.testing.assert_array_equal(model.predict(X), individual)
        self.assertIn(-1, individual)  # el caso incluye anomalías reales


class TestSaveBatch(unittest.TestCase):

    def test_un_insert_y_un_commit_por_lote(self):
        db = DatabaseManager({})
        conn = mock.MagicMock()
        conn.closed = 0
        db.conn = conn
        rows = [("A", "t5", 3.0, False), ("B", "t6", 30.0, True)]
        with mock.patch("streaming.anomaly_detector.execute_values") as ev:
            db.save_batch(rows)
        ev.assert_called_once()
        self.assertEqual(ev.call_args.args[2], rows)
        conn.commit.assert_called_once()

    def test_lote_vacio_no_toca_la_base(self):
        db = DatabaseManager({})
        conn = mock.MagicMock()
        conn.closed = 0
        db.conn = conn
        with mock.patch("streaming.anomaly_detector.execute_values") as ev:
            db.save_batch([])
        ev.assert_not_called()
        conn.commit.assert_not_called()


if __name__ == "__main__":
    unittest.main()
