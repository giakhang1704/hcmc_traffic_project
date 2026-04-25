"""
Continuous Fine-tuning Worker for GRU Model
"""
import os
import json
import logging
import sys
import numpy as np
import torch
import torch.nn as nn
from datetime import datetime
from collections import deque
from kafka import KafkaConsumer, KafkaProducer
from pathlib import Path

from model_1 import TGCN
sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..'))
from utils.time_encoding import encode_time_features, extract_time_components
from graph import edge_index, edge_weight, node_list, node_to_idx

logging.basicConfig(level=logging.INFO, format='%(asctime)s - [GRU FT] - %(message)s')

KAFKA_BROKER = 'kafka:19092'
CONSUME_TOPIC = 'traffic.feature'
PRODUCE_TOPIC = 'model.finetuned'

# ============================================
# CẤU HÌNH ĐỒNG BỘ VÀ TỐI ƯU FINE-TUNE
# ============================================
WINDOW_SIZE = 3
BATCH_SIZE = 16
FINETUNE_INTERVAL = 32
LEARNING_RATE = 0.0001
NUM_EPOCHS_PER_BATCH = 3

NUM_NODES = len(node_list)
NUM_FEATURES = 13

# Mảng gồm 9 giá trị: [Speed, TravelTime, FreeSpeed, FreeTravelTime, Incident, Temp, Hum, Wind, Vis]
FEATURE_MEANS = np.array([19.564741, 799.571594, 30.122337, 500.475311, 0.0, 31.281614, 56.04697, 3.399138, 8.995898], dtype=np.float32)
FEATURE_STDS = np.array([6.569058, 825.169006, 7.928298, 514.192749, 1e-05, 3.098041, 3.575646, 0.344204, 0.579564], dtype=np.float32)

MODEL_DIR = Path(os.path.dirname(os.path.abspath(__file__)))
CHECKPOINT_DIR = MODEL_DIR / 'checkpoints'
CHECKPOINT_DIR.mkdir(exist_ok=True)

PROD_MODEL_PATH = MODEL_DIR / 'gru_model_v1.pt'
LATEST_CHECKPOINT_PATH = CHECKPOINT_DIR / 'gru_model_latest.pt'
BEST_CHECKPOINT_PATH = CHECKPOINT_DIR / 'gru_model_best.pt'

class FineTuningBuffer:
    def __init__(self, window_size=3):
        self.window_size = window_size
        self.current_timestamp = None
        self.current_graph_snapshot = np.zeros((NUM_NODES, NUM_FEATURES), dtype=np.float32)
        self.window_buffer = deque(maxlen=window_size)
        self.free_flow_cache = {}
    
    def add_feature(self, feature_data):
        location = feature_data.get('location_name', '').replace('Vong_Xoay_Lang_Cha_Ca', 'Lang_Cha_Ca')
        if location not in node_list: return []
        
        msg_time = feature_data.get('time')
        node_idx = node_to_idx[location]
        
        raw_features = [
            float(feature_data.get('current_speed', feature_data.get('currentSpeed', 0.0))),
            float(feature_data.get('currentTravelTime', 0.0)),
            float(feature_data.get('free_flow_speed', feature_data.get('freeFlowSpeed', 0.0))),
            float(feature_data.get('freeFlowTravelTime', 0.0)),
            float(feature_data.get('incident_count', 0)),
            float(feature_data.get('temperature', 0.0)),
            float(feature_data.get('humidity', 0.0)),
            float(feature_data.get('wind_speed', 0.0)),
            float(feature_data.get('visibility', 0.0))
        ]
        
        time_features = [0.0, 0.0, 0.0, 0.0]
        if msg_time:
            try:
                hour, minute, second, weekday = extract_time_components(msg_time)
                time_features = encode_time_features(hour, minute, second, weekday)
            except Exception: pass
            
        feature_vector = raw_features + time_features
        
        complete_samples = []
        if self.current_timestamp is not None and msg_time != self.current_timestamp:
            self.window_buffer.append(self.current_graph_snapshot.copy())
            if len(self.window_buffer) == self.window_size:
                x_sample = np.array(list(self.window_buffer), dtype=np.float32)
                y_sample = self.current_graph_snapshot[:, 0].copy() # Tốc độ thực tại t+1
                complete_samples.append((x_sample, y_sample, msg_time))
        
        self.current_timestamp = msg_time
        self.current_graph_snapshot[node_idx] = np.array(feature_vector, dtype=np.float32)
        
        return complete_samples

class GRUFineTuner:
    def __init__(self):
        self.device = torch.device('cuda' if torch.cuda.is_available() else 'cpu')
        self.model = TGCN(num_node_features=NUM_FEATURES, hidden_dim=32, num_horizons=3)
        self.load_production_model()
        self.optimizer = torch.optim.Adam(self.model.parameters(), lr=LEARNING_RATE)
        self.loss_fn = nn.MSELoss()
        self.best_loss = float('inf')
        self.finetuned_steps = 0
        
    def load_production_model(self):
        try:
            if PROD_MODEL_PATH.exists():
                self.model.load_state_dict(torch.load(PROD_MODEL_PATH, map_location=self.device))
                logging.info(f"Loaded production model from {PROD_MODEL_PATH}")
        except Exception as e:
            logging.error(f"Error loading model: {e}")
        self.model.to(self.device)
    
    def finetune_batch(self, batch_samples):
        self.model.train()
        batch_loss = 0.0
        
        for x_sample, y_sample, ts in batch_samples:
            try:
                x_normalized = x_sample.copy()
                # Chuẩn hóa 9 cột y chang inference và training
                x_normalized[:, :, :9] = (x_normalized[:, :, :9] - FEATURE_MEANS) / FEATURE_STDS
                x_tensor = torch.tensor(x_normalized, dtype=torch.float32).unsqueeze(0).to(self.device)
                
                # Normalize y_target bằng mean/std của speed
                y_normalized = (y_sample - FEATURE_MEANS[0]) / FEATURE_STDS[0]
                y_tensor = torch.tensor(y_normalized, dtype=torch.float32).to(self.device)
                
                edge_idx = edge_index.to(self.device)
                edge_w = edge_weight.to(self.device)
                
                predictions = self.model(x_tensor, edge_idx, edge_w)
                pred_5m = predictions[:, :, 0].squeeze(0)
                
                loss = self.loss_fn(pred_5m, y_tensor)
                self.optimizer.zero_grad()
                loss.backward()
                torch.nn.utils.clip_grad_norm_(self.model.parameters(), max_norm=1.0)
                self.optimizer.step()
                
                batch_loss += loss.item()
            except Exception as e:
                continue
                
        avg_loss = batch_loss / max(len(batch_samples), 1)
        self.finetuned_steps += 1
        return avg_loss
    
    def save_checkpoint(self, is_best=False):
        torch.save(self.model.state_dict(), LATEST_CHECKPOINT_PATH)
        if is_best: torch.save(self.model.state_dict(), BEST_CHECKPOINT_PATH)
    
    def promote_to_production(self):
        try:
            import shutil
            shutil.copy(LATEST_CHECKPOINT_PATH, PROD_MODEL_PATH)
            return True
        except Exception: return False

def main():
    buffer = FineTuningBuffer(window_size=WINDOW_SIZE)
    finetuner = GRUFineTuner()
    
    consumer = KafkaConsumer(
        CONSUME_TOPIC, bootstrap_servers=[KAFKA_BROKER],
        value_deserializer=lambda m: json.loads(m.decode('utf-8')) if m else {},
        auto_offset_reset='earliest', max_poll_records=32, group_id='gru_finetuner_group'
    )
    producer = KafkaProducer(bootstrap_servers=[KAFKA_BROKER], value_serializer=lambda x: json.dumps(x).encode('utf-8'))
    accumulated_samples = deque(maxlen=FINETUNE_INTERVAL)
    
    for message in consumer:
        complete_samples = buffer.add_feature(message.value)
        for x, y, ts in complete_samples:
            accumulated_samples.append((x, y, ts))
            
            if len(accumulated_samples) == FINETUNE_INTERVAL:
                for epoch in range(NUM_EPOCHS_PER_BATCH):
                    avg_loss = finetuner.finetune_batch(list(accumulated_samples))
                    promoted = False
                    
                    if avg_loss < finetuner.best_loss:
                        finetuner.best_loss = avg_loss
                        finetuner.save_checkpoint(is_best=True)
                        promoted = finetuner.promote_to_production()
                        logging.info(f"Epoch {epoch+1} - Loss tiến bộ: {avg_loss:.6f}. Đã promote model.")
                    else:
                        finetuner.save_checkpoint(is_best=False)
                
                producer.send(PRODUCE_TOPIC, value={
                    "timestamp": datetime.now().isoformat(),
                    "event": "model_finetuned", "steps": finetuner.finetuned_steps,
                    "best_loss": float(finetuner.best_loss), "promoted_to_production": promoted
                })
                accumulated_samples.clear()

if __name__ == "__main__":
    main()