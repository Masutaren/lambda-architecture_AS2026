"""
=========================================================
SPEED LAYER: DETECTOR DE ANOMALÍAS EN TIEMPO REAL
=========================================================
Este módulo implementa la Speed Layer de la Arquitectura Lambda.

- Consume datos en tiempo real desde Kafka.
- Utiliza un modelo de Machine Learning (Isolation Forest) desde MLflow.
- Implementa una VENTANA DESLIZANTE para análisis continuo.
- Procesa el stream en MICRO-LOTES: cada lectura de Kafka se evalúa con una
  sola llamada al modelo y se guarda con un solo INSERT y un commit.
- Provee inmediatez en la detección de eventos críticos.
"""

import json
import os
import time
import pandas as pd
import numpy as np
import mlflow
import mlflow.sklearn
from mlflow.tracking import MlflowClient
import psycopg2
from psycopg2.extras import execute_values
from kafka import KafkaConsumer
from collections import deque
from dotenv import load_dotenv

# Cargar variables de entorno
load_dotenv()

# --- CONFIGURACIÓN ---
KAFKA_BROKER = os.getenv("KAFKA_BROKER", "localhost:9092")
TOPIC_INPUT = os.getenv("KAFKA_TOPIC_RAW", "ecg_raw")
MLFLOW_URI = os.getenv("MLFLOW_URI", "http://localhost:5001")
DB_CONFIG = {
    "host": os.getenv("DB_HOST", "localhost"),
    "port": os.getenv("DB_PORT", "5432"),
    "dbname": os.getenv("DB_NAME", "medical_iot"),
    "user": os.getenv("DB_USER", "admin"),
    "password": os.getenv("DB_PASSWORD", "admin")
}

# Parámetros del modelo
WINDOW_SIZE = 100  # Debe coincidir con el entrenamiento en batch/train_model.py

# Parámetros de micro-lote (Speed Layer)
# - SPEED_BATCH_SIZE: máximo de mensajes que se leen de Kafka en cada poll().
# - SPEED_BATCH_TIMEOUT_MS: espera máxima de poll() cuando no hay mensajes.
BATCH_MAX_RECORDS = int(os.getenv("SPEED_BATCH_SIZE", "200"))
BATCH_TIMEOUT_MS = int(os.getenv("SPEED_BATCH_TIMEOUT_MS", "500"))

# --- GESTIÓN DE MODELO ---
def load_latest_model():
    print(f"[SPEED LAYER] Conectando a MLflow en {MLFLOW_URI}...")
    mlflow.set_tracking_uri(MLFLOW_URI)
    model_name = "model_ecg"
    
    try:
        client = MlflowClient(tracking_uri=MLFLOW_URI)
        # Buscar dinámicamente la versión más reciente del modelo registrado
        registered_versions = client.get_latest_versions(model_name)
        
        if registered_versions:
            highest_version = max(int(v.version) for v in registered_versions)
            model_uri = f"models:/{model_name}/{highest_version}"
            print(f"Detectada versión más reciente en MLflow: v{highest_version}")
        else:
            model_uri = f"models:/{model_name}/latest"
            
        model = mlflow.sklearn.load_model(model_uri)
        print(f"✅ Modelo '{model_name}' cargado exitosamente desde MLflow ({model_uri}).")
        return model
        
    except Exception as e:
        # Fallback a versión 1 si get_latest_versions falla pero el artefacto existe
        try:
            fallback_uri = f"models:/{model_name}/1"
            model = mlflow.sklearn.load_model(fallback_uri)
            print(f"✅ Modelo '{model_name}' (v1) cargado mediante fallback directo.")
            return model
        except Exception:
            pass
            
        print(f"⚠️ No se pudo cargar el modelo desde MLflow: {e}")
        print("Falla crítica: Asegúrate de haber ejecutado el entrenamiento primero (batch/train_model.py).")
        return None

# --- GESTIÓN DE BASE DE DATOS OPTIMIZADA ---
class DatabaseManager:
    """Gestiona una conexión persistente reutilizable a PostgreSQL con auto-reconexión"""
    def __init__(self, config):
        self.config = config
        self.conn = None

    def get_connection(self):
        if self.conn is None or self.conn.closed != 0:
            self.conn = psycopg2.connect(**self.config)
        return self.conn

    def init_table(self):
        try:
            conn = self.get_connection()
            with conn.cursor() as cur:
                cur.execute("""
                    CREATE TABLE IF NOT EXISTS cardiac_anomalies (
                        id SERIAL PRIMARY KEY,
                        patient_id VARCHAR(50),
                        timestamp TIMESTAMP,
                        ecg_value FLOAT,
                        is_anomaly BOOLEAN
                    );
                """)
            conn.commit()
            print("✅ Tabla 'cardiac_anomalies' verificada/inicializada en PostgreSQL.")
        except Exception as e:
            print(f"⚠️ Advertencia al inicializar tabla en DB: {e}")

    def save_anomaly(self, patient_id, timestamp, ecg_value, is_anomaly):
        try:
            conn = self.get_connection()
            with conn.cursor() as cur:
                cur.execute("""
                    INSERT INTO cardiac_anomalies (patient_id, timestamp, ecg_value, is_anomaly)
                    VALUES (%s, %s, %s, %s)
                """, (patient_id, timestamp, ecg_value, is_anomaly))
            conn.commit()
        except Exception as e:
            print(f"Error guardando en DB: {e}")
            # Resetear la conexión si se interrumpió el socket TCP
            if self.conn:
                try:
                    self.conn.close()
                except Exception:
                    pass
                self.conn = None

    def save_batch(self, rows):
        """Guarda un micro-lote de filas (patient_id, timestamp, ecg_value, is_anomaly)
        con un solo INSERT múltiple y un commit."""
        if not rows:
            return
        try:
            conn = self.get_connection()
            with conn.cursor() as cur:
                execute_values(cur, """
                    INSERT INTO cardiac_anomalies (patient_id, timestamp, ecg_value, is_anomaly)
                    VALUES %s
                """, rows)
            conn.commit()
        except Exception as e:
            print(f"Error guardando lote en DB ({len(rows)} filas): {e}")
            # Resetear la conexión si se interrumpió el socket TCP
            if self.conn:
                try:
                    self.conn.close()
                except Exception:
                    pass
                self.conn = None

    def close(self):
        if self.conn and not self.conn.closed:
            try:
                self.conn.close()
            except Exception:
                pass

# --- MICRO-LOTES ---
def build_windows(messages, patient_buffers, window_size=WINDOW_SIZE):
    """Actualiza la ventana deslizante de cada paciente en el orden de llegada.

    Devuelve dos listas alineadas, con un elemento por cada mensaje cuya ventana
    quedó llena: metadatos (patient_id, timestamp, ecg_value) y una copia de la
    ventana en ese instante. Es el mismo criterio que el procesamiento mensaje
    por mensaje: los buffers se conservan entre lotes.
    """
    meta, windows = [], []
    for data in messages:
        p_id = data['patient_id']
        val = data['ecg_value']
        ts = data['timestamp']

        if p_id not in patient_buffers:
            patient_buffers[p_id] = deque(maxlen=window_size)

        # Agregar a la ventana deslizante
        patient_buffers[p_id].append(val)

        # Cuando la ventana está llena, el mensaje se evalúa
        if len(patient_buffers[p_id]) == window_size:
            meta.append((p_id, ts, val))
            windows.append(list(patient_buffers[p_id]))
    return meta, windows


def evaluate_batch(model, meta, windows):
    """Evalúa todas las ventanas del lote con una sola llamada al modelo.

    Isolation Forest devuelve -1 para anomalía y 1 para normal.
    Devuelve filas (patient_id, timestamp, ecg_value, is_anomaly).
    """
    if not windows:
        return []
    predictions = model.predict(np.array(windows))
    return [(p_id, ts, val, bool(pred == -1))
            for (p_id, ts, val), pred in zip(meta, predictions)]


# --- PROCESAMIENTO STREAMING ---
def run_anomaly_detector():
    model = load_latest_model()
    if not model:
        return

    # Inicializar gestor persistente de DB y crear tabla si no existe
    db = DatabaseManager(DB_CONFIG)
    db.init_table()

    print(f"[SPEED LAYER] Escuchando stream en {TOPIC_INPUT} "
          f"(micro-lotes de hasta {BATCH_MAX_RECORDS} mensajes, espera {BATCH_TIMEOUT_MS} ms)...")
    
    try:
        consumer = KafkaConsumer(
            TOPIC_INPUT,
            bootstrap_servers=[KAFKA_BROKER],
            value_deserializer=lambda m: json.loads(m.decode('utf-8')),
            auto_offset_reset='latest' # En la Speed Layer nos interesa lo más reciente
        )
    except Exception as e:
        print(f"❌ Error conectando a Kafka: {e}")
        db.close()
        return

    # Diccionario para mantener ventanas deslizantes por paciente
    # Permite escalar a múltiples sensores simultáneos
    patient_buffers = {}

    try:
        while True:
            # Micro-lote: poll() devuelve de inmediato los mensajes disponibles
            # (hasta BATCH_MAX_RECORDS) o espera hasta BATCH_TIMEOUT_MS si no hay.
            records = consumer.poll(timeout_ms=BATCH_TIMEOUT_MS, max_records=BATCH_MAX_RECORDS)
            messages = [msg.value for partition_msgs in records.values() for msg in partition_msgs]
            if not messages:
                continue

            meta, windows = build_windows(messages, patient_buffers)
            rows = evaluate_batch(model, meta, windows)

            for p_id, ts, val, is_anomaly in rows:
                if is_anomaly:
                    print(f"🚨 ANOMALÍA DETECTADA | Paciente: {p_id} | Valor: {val:.4f}")

            # Guardamos el lote en la Serving Layer a través de la conexión persistente
            db.save_batch(rows)
    except KeyboardInterrupt:
        print("\n[SPEED LAYER] Deteniendo detector...")
    finally:
        consumer.close()
        db.close()

if __name__ == "__main__":
    run_anomaly_detector()