import math
from typing import Tuple

import torch
import torch.nn as nn
import torch.nn.functional as F


# ==============================================================================
# 1. Residual MLP + Station/Basin Embeddings (Tabular)
# ==============================================================================
class _ResBlock(nn.Module):
    def __init__(self, dim: int, dropout: float = 0.15):
        super().__init__()
        self.block = nn.Sequential(
            nn.LayerNorm(dim),
            nn.SiLU(),
            nn.Dropout(dropout),
            nn.Linear(dim, dim),
            nn.LayerNorm(dim),
            nn.SiLU(),
            nn.Dropout(dropout),
            nn.Linear(dim, dim),
        )

    def forward(self, x: torch.Tensor) -> torch.Tensor:
        return x + self.block(x)


class ResidualMLPNet(nn.Module):
    def __init__(
        self,
        tab_dim: int,
        n_stations: int = 50,
        n_basins: int = 10,
        hidden_dim: int = 128,
        dropout: float = 0.15,
        task: str = "reg",
    ):
        super().__init__()
        self.task = task
        self.st_emb = nn.Embedding(n_stations, 16)
        self.bs_emb = nn.Embedding(n_basins, 6)

        in_dim = tab_dim + 16 + 6
        self.in_proj = nn.Linear(in_dim, hidden_dim)
        self.res1 = _ResBlock(hidden_dim, dropout)
        self.res2 = _ResBlock(hidden_dim, dropout)
        self.head = nn.Sequential(
            nn.LayerNorm(hidden_dim),
            nn.SiLU(),
            nn.Linear(hidden_dim, 1),
        )
        # Nhánh nối tắt tuyến tính trực tiếp từ đặc trưng bảng -> bảo toàn khả năng ngoại suy đỉnh lũ
        self.linear_skip = nn.Linear(tab_dim, 1)

    def forward(
        self,
        x_tab: torch.Tensor,
        station_idx: torch.Tensor,
        basin_idx: torch.Tensor,
    ) -> torch.Tensor:
        h = torch.cat([x_tab, self.st_emb(station_idx), self.bs_emb(basin_idx)], dim=-1)
        h = self.in_proj(h)
        h = self.res1(h)
        h = self.res2(h)
        out = self.head(h) + self.linear_skip(x_tab)
        return out.squeeze(-1)


# ==============================================================================
# 2. Bi-GRU + Temporal Attention + Station/Basin Embeddings
# ==============================================================================
class BiGRUAttentionNet(nn.Module):
    def __init__(
        self,
        seq_dim: int,
        ctx_dim: int,
        n_stations: int = 50,
        n_basins: int = 10,
        hidden_dim: int = 64,
        num_layers: int = 2,
        dropout: float = 0.15,
        task: str = "reg",
    ):
        super().__init__()
        self.task = task
        self.st_emb = nn.Embedding(n_stations, 16)
        self.bs_emb = nn.Embedding(n_basins, 6)

        self.gru = nn.GRU(
            input_size=seq_dim,
            hidden_size=hidden_dim,
            num_layers=num_layers,
            batch_first=True,
            bidirectional=True,
            dropout=dropout if num_layers > 1 else 0.0,
        )
        gru_out_dim = hidden_dim * 2
        static_ctx_dim = ctx_dim + 16 + 6

        # Additive Attention điều kiện hóa theo ngữ cảnh ngày t / t+1 & trạm
        self.attn_h = nn.Linear(gru_out_dim, 64)
        self.attn_q = nn.Linear(static_ctx_dim, 64)
        self.attn_v = nn.Linear(64, 1)

        fusion_dim = gru_out_dim * 2 + static_ctx_dim
        self.fusion = nn.Sequential(
            nn.LayerNorm(fusion_dim),
            nn.Linear(fusion_dim, 128),
            nn.SiLU(),
            nn.Dropout(dropout),
            nn.Linear(128, 64),
            nn.SiLU(),
            nn.Linear(64, 1),
        )
        # Skip tuyến tính từ ngữ cảnh hiện tại/tương lai + quan trắc ngày t
        self.linear_skip = nn.Linear(ctx_dim + seq_dim, 1)

    def forward(
        self,
        x_seq: torch.Tensor,
        x_ctx: torch.Tensor,
        station_idx: torch.Tensor,
        basin_idx: torch.Tensor,
    ) -> torch.Tensor:
        gru_out, _ = self.gru(x_seq)  # (B, L, 2*H)
        static_ctx = torch.cat([x_ctx, self.st_emb(station_idx), self.bs_emb(basin_idx)], dim=-1)

        # Trọng số Attention trên L=7 bước thời gian
        scores = self.attn_v(
            torch.tanh(self.attn_h(gru_out) + self.attn_q(static_ctx).unsqueeze(1))
        ).squeeze(-1)  # (B, L)
        weights = torch.softmax(scores, dim=-1)
        attn_vec = torch.bmm(weights.unsqueeze(1), gru_out).squeeze(1)  # (B, 2*H)

        last_step = gru_out[:, -1, :]
        fused = torch.cat([attn_vec, last_step, static_ctx], dim=-1)
        skip_in = torch.cat([x_ctx, x_seq[:, -1, :]], dim=-1)
        out = self.fusion(fused) + self.linear_skip(skip_in)
        return out.squeeze(-1)


# ==============================================================================
# 3. Temporal Fusion Transformer (TFT — thuần PyTorch, ONNX-safe)
# ==============================================================================
class GatedResidualNetwork(nn.Module):
    def __init__(
        self,
        input_dim: int,
        hidden_dim: int,
        output_dim: int = None,
        context_dim: int = None,
        dropout: float = 0.1,
    ):
        super().__init__()
        out_dim = output_dim if output_dim is not None else input_dim
        self.fc1 = nn.Linear(input_dim, hidden_dim)
        self.ctx_proj = nn.Linear(context_dim, hidden_dim, bias=False) if context_dim is not None else None
        self.fc2 = nn.Linear(hidden_dim, out_dim * 2)  # cho cơ chế cổng GLU
        self.dropout = nn.Dropout(dropout)
        self.skip = nn.Linear(input_dim, out_dim) if input_dim != out_dim else nn.Identity()
        self.norm = nn.LayerNorm(out_dim)

    def forward(self, x: torch.Tensor, context: torch.Tensor = None) -> torch.Tensor:
        h = self.fc1(x)
        if self.ctx_proj is not None and context is not None:
            h = h + self.ctx_proj(context)
        h = F.elu(h)
        h = self.dropout(self.fc2(h))
        val, gate = torch.chunk(h, 2, dim=-1)
        gated = val * torch.sigmoid(gate)
        return self.norm(self.skip(x) + gated)


class VariableSelectionNetwork(nn.Module):
    """Mạng chọn biến chuẩn TFT: học trọng số mềm cho từng biến đầu vào."""

    def __init__(
        self,
        num_vars: int,
        d_model: int,
        context_dim: int = None,
        dropout: float = 0.1,
    ):
        super().__init__()
        self.num_vars = num_vars
        self.d_model = d_model
        # Chiếu từng biến vô hướng độc lập lên không gian d_model
        self.var_weight = nn.Parameter(torch.randn(num_vars, d_model) * 0.05)
        self.var_bias = nn.Parameter(torch.zeros(num_vars, d_model))

        self.var_grns = nn.ModuleList(
            [GatedResidualNetwork(d_model, d_model, d_model, dropout=dropout) for _ in range(num_vars)]
        )
        self.weight_grn = GatedResidualNetwork(
            input_dim=num_vars * d_model,
            hidden_dim=d_model,
            output_dim=num_vars,
            context_dim=context_dim,
            dropout=dropout,
        )

    def forward(
        self,
        x: torch.Tensor,
        context: torch.Tensor = None,
    ) -> Tuple[torch.Tensor, torch.Tensor]:
        # x: (..., num_vars) -> projected: (..., num_vars, d_model)
        proj = x.unsqueeze(-1) * self.var_weight + self.var_bias
        flat = proj.reshape(*x.shape[:-1], self.num_vars * self.d_model)
        weights = torch.softmax(self.weight_grn(flat, context), dim=-1)  # (..., num_vars)

        transformed = []
        for i, grn in enumerate(self.var_grns):
            transformed.append(grn(proj[..., i, :]))
        stacked = torch.stack(transformed, dim=-2)  # (..., num_vars, d_model)
        combined = torch.sum(stacked * weights.unsqueeze(-1), dim=-2)  # (..., d_model)
        return combined, weights


class ExplicitMultiHeadAttention(nn.Module):
    """Multi-Head Attention viết tường minh bằng matmul để export ONNX ổn định tuyệt đối."""

    def __init__(self, d_model: int, num_heads: int = 4, dropout: float = 0.1):
        super().__init__()
        assert d_model % num_heads == 0
        self.d_model = d_model
        self.num_heads = num_heads
        self.head_dim = d_model // num_heads
        self.scale = 1.0 / math.sqrt(self.head_dim)

        self.q_proj = nn.Linear(d_model, d_model)
        self.k_proj = nn.Linear(d_model, d_model)
        self.v_proj = nn.Linear(d_model, d_model)
        self.out_proj = nn.Linear(d_model, d_model)
        self.dropout = nn.Dropout(dropout)

    def forward(self, x: torch.Tensor) -> torch.Tensor:
        bsz, seq_len, _ = x.shape
        q = self.q_proj(x).view(bsz, seq_len, self.num_heads, self.head_dim).transpose(1, 2)
        k = self.k_proj(x).view(bsz, seq_len, self.num_heads, self.head_dim).transpose(1, 2)
        v = self.v_proj(x).view(bsz, seq_len, self.num_heads, self.head_dim).transpose(1, 2)

        attn = torch.matmul(q, k.transpose(-2, -1)) * self.scale
        attn = self.dropout(torch.softmax(attn, dim=-1))
        out = torch.matmul(attn, v).transpose(1, 2).contiguous().view(bsz, seq_len, self.d_model)
        return self.out_proj(out)


class TemporalFusionTransformer(nn.Module):
    def __init__(
        self,
        seq_dim: int,
        ctx_dim: int,
        n_stations: int = 50,
        n_basins: int = 10,
        d_model: int = 64,
        num_heads: int = 4,
        dropout: float = 0.1,
        task: str = "reg",
    ):
        super().__init__()
        self.task = task
        self.d_model = d_model

        # 1. Static Covariate Encoder (station_id + basin)
        self.st_emb = nn.Embedding(n_stations, d_model // 2)
        self.bs_emb = nn.Embedding(n_basins, d_model // 2)
        self.static_grn_s = GatedResidualNetwork(d_model, d_model, d_model, dropout=dropout)  # cho VSN
        self.static_grn_h = GatedResidualNetwork(d_model, d_model, d_model, dropout=dropout)  # h0 LSTM
        self.static_grn_c = GatedResidualNetwork(d_model, d_model, d_model, dropout=dropout)  # c0 LSTM
        self.static_grn_e = GatedResidualNetwork(d_model, d_model, d_model, dropout=dropout)  # enrichment

        # 2. Variable Selection Networks (Past Observed + Known Future/Context)
        self.past_vsn = VariableSelectionNetwork(seq_dim, d_model, context_dim=d_model, dropout=dropout)
        self.ctx_vsn = VariableSelectionNetwork(ctx_dim, d_model, context_dim=d_model, dropout=dropout)

        # 3. Locality Enhancement (LSTM Encoder) + Gated Skip
        self.lstm = nn.LSTM(d_model, d_model, num_layers=1, batch_first=True)
        self.lstm_gate = nn.Linear(d_model, d_model * 2)
        self.lstm_norm = nn.LayerNorm(d_model)

        # 4. Static Enrichment + Temporal Self-Attention + Position-wise FF
        self.enrichment_grn = GatedResidualNetwork(d_model, d_model, d_model, context_dim=d_model, dropout=dropout)
        self.mha = ExplicitMultiHeadAttention(d_model, num_heads=num_heads, dropout=dropout)
        self.attn_gate = nn.Linear(d_model, d_model * 2)
        self.attn_norm = nn.LayerNorm(d_model)
        self.ff_grn = GatedResidualNetwork(d_model, d_model, d_model, dropout=dropout)
        self.final_norm = nn.LayerNorm(d_model)

        # 5. Output Head (+ skip tuyến tính cho ngoại suy đỉnh lũ cực đoan)
        self.linear_skip = nn.Linear(ctx_dim + seq_dim, 1)
        if task == "reg":
            # Dự báo [p50_res, delta_low, delta_high] -> bảo đảm P10 <= P50 <= P90
            self.head = nn.Linear(d_model, 3)
        else:
            self.head = nn.Linear(d_model, 1)

    def _glu_add_norm(self, residual: torch.Tensor, x: torch.Tensor, gate_layer: nn.Linear, norm: nn.LayerNorm):
        val, gate = torch.chunk(gate_layer(x), 2, dim=-1)
        return norm(residual + val * torch.sigmoid(gate))

    def forward_with_weights(
        self,
        x_seq: torch.Tensor,
        x_ctx: torch.Tensor,
        station_idx: torch.Tensor,
        basin_idx: torch.Tensor,
    ) -> Tuple[torch.Tensor, torch.Tensor, torch.Tensor]:
        static_in = torch.cat([self.st_emb(station_idx), self.bs_emb(basin_idx)], dim=-1)
        c_s = self.static_grn_s(static_in)
        c_h = self.static_grn_h(static_in).unsqueeze(0)  # (1, B, D)
        c_c = self.static_grn_c(static_in).unsqueeze(0)  # (1, B, D)
        c_e = self.static_grn_e(static_in)

        # Variable Selection
        seq_len = x_seq.shape[1]
        c_s_seq = c_s.unsqueeze(1).expand(-1, seq_len, -1)
        past_emb, past_w = self.past_vsn(x_seq, c_s_seq)  # (B, 7, D), (B, 7, 5)
        ctx_emb, ctx_w = self.ctx_vsn(x_ctx, c_s)         # (B, D),    (B, F_ctx)

        # LSTM Encoder + Gated Skip
        lstm_out, _ = self.lstm(past_emb, (c_h, c_c))
        temporal = self._glu_add_norm(past_emb, lstm_out, self.lstm_gate, self.lstm_norm)

        # Ghép token tương lai t+1 vào cuối chuỗi -> (B, 8, D)
        seq_all = torch.cat([temporal, ctx_emb.unsqueeze(1)], dim=1)

        # Static Enrichment -> Multi-Head Attention -> Feed-Forward
        c_e_all = c_e.unsqueeze(1).expand(-1, seq_all.shape[1], -1)
        enriched = self.enrichment_grn(seq_all, c_e_all)
        attn_out = self.mha(enriched)
        attn_res = self._glu_add_norm(enriched, attn_out, self.attn_gate, self.attn_norm)
        ff_out = self.final_norm(seq_all + self.ff_grn(attn_res))

        # Lấy biểu diễn của bước mục tiêu t+1 (vị trí cuối)
        dec_out = ff_out[:, -1, :]
        skip_val = self.linear_skip(torch.cat([x_ctx, x_seq[:, -1, :]], dim=-1))

        if self.task == "reg":
            raw = self.head(dec_out)
            p50 = raw[:, 0:1] + skip_val
            p10 = p50 - F.softplus(raw[:, 1:2])
            p90 = p50 + F.softplus(raw[:, 2:3])
            out = torch.cat([p10, p50, p90], dim=-1)  # (B, 3)
        else:
            out = (self.head(dec_out) + skip_val).squeeze(-1)  # (B,)

        return out, past_w, ctx_w

    def forward(
        self,
        x_seq: torch.Tensor,
        x_ctx: torch.Tensor,
        station_idx: torch.Tensor,
        basin_idx: torch.Tensor,
    ) -> torch.Tensor:
        out, _, _ = self.forward_with_weights(x_seq, x_ctx, station_idx, basin_idx)
        return out


class ProbExportWrapper(nn.Module):
    """Bọc sigmoid khi xuất ONNX cho bài toán phân loại để trả thẳng flood_prob in [0, 1]."""

    def __init__(self, base_model: nn.Module):
        super().__init__()
        self.base_model = base_model

    def forward(self, *args) -> torch.Tensor:
        return torch.sigmoid(self.base_model(*args))