"""MeshBrain Control Center: local operator dashboard, task workbench and device onboarding."""
from __future__ import annotations

import ipaddress
import json
import os
import re
import socket
import sqlite3
import subprocess
import sys
import time
import uuid
from contextlib import closing
from datetime import datetime, timezone
from pathlib import Path
from urllib.parse import urlsplit

import requests
from flask import Response, jsonify, request, send_file

MAX_IMAGE_BYTES = 8 * 1024 * 1024
MAX_BATCH_IMAGES = 5
MAX_BATCH_IMAGE_BYTES = MAX_IMAGE_BYTES * MAX_BATCH_IMAGES
MAX_TEXT_CHARS = 2200  # Legacy summarize path remains safe across deployed Android workers.
MAX_LLM_INPUT_CHARS = 16_000  # Conservative first-release bound for the local 1.5B model context.
IMAGE_SUFFIXES = {".jpg", ".jpeg", ".png", ".bmp", ".tif", ".tiff"}
TEXT_SUFFIXES = {".txt", ".md", ".csv"}

DASHBOARD_HTML = r'''<!doctype html>
<html lang="en">
<head>
<meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"><meta name="color-scheme" content="dark">
<title>MeshBrain Control Center</title>
<style>
:root{--bg:#09111f;--panel:#101d31;--panel2:#14243c;--line:#263b59;--text:#e9f1ff;--muted:#91a5c2;--cyan:#5bd4e8;--green:#38d7a1;--yellow:#edc36c;--red:#ff788c;--blue:#83aefc;--shadow:0 16px 40px #0003}
*{box-sizing:border-box}body{margin:0;background:radial-gradient(ellipse at 78% -15%,#1b3b60 0,transparent 40%),var(--bg);color:var(--text);font:14px/1.5 Inter,Segoe UI,Arial,sans-serif}button,input,textarea,select{font:inherit}button{cursor:pointer}.shell{max-width:1580px;margin:auto;padding:25px 28px 48px}.top{display:flex;justify-content:space-between;align-items:center;gap:16px;margin-bottom:18px}.brand{display:flex;gap:12px;align-items:center}.logo{width:43px;height:43px;border:1px solid #3b668e;border-radius:13px;background:linear-gradient(145deg,#1f4d70,#15243c);display:grid;place-items:center;color:var(--cyan);font-size:20px;font-weight:800}.brand h1{margin:0;font-size:20px}.brand p{margin:1px 0 0;color:var(--muted);font-size:11px}.topright{display:flex;align-items:center;gap:11px;color:var(--muted);font-size:11px}.live{padding:7px 11px;border:1px solid #285b55;border-radius:99px;color:#91e6cc;background:#102e2d}.dot{display:inline-block;width:7px;height:7px;border-radius:50%;background:var(--green);margin-right:6px}.btn{border:1px solid #355477;color:#deebff;background:#1a304e;padding:8px 12px;border-radius:8px}.btn:hover{background:#244365}.btn.primary{background:#17677a;border-color:#258da3;color:#fff}.btn.danger{background:#512536;border-color:#824052}.btn:disabled{opacity:.48;cursor:wait}.nav{display:flex;gap:6px;flex-wrap:wrap;border-bottom:1px solid var(--line);padding-bottom:13px;margin-bottom:18px}.nav button{border:1px solid transparent;background:transparent;color:var(--muted);padding:8px 13px;border-radius:8px}.nav button.active{color:#e9f5ff;background:#172b47;border-color:#2e4b70}.notice{display:none;margin:0 0 15px;padding:11px 14px;border-radius:10px;border:1px solid var(--line);background:var(--panel);color:var(--muted)}.notice.show{display:block}.notice.error{border-color:#713a4a;color:#ffb4c0}.view{display:none}.view.active{display:block}.stats{display:grid;grid-template-columns:repeat(4,minmax(0,1fr));gap:12px;margin-bottom:15px}.stat,.panel{background:linear-gradient(160deg,#142139f5,#0e192bf5);border:1px solid var(--line);border-radius:14px;box-shadow:var(--shadow)}.stat{padding:14px 16px;min-height:96px}.label{font-size:10px;text-transform:uppercase;letter-spacing:1px;color:var(--muted)}.value{font-size:27px;font-weight:750;margin-top:3px}.hint,.sub{font-size:11px;color:var(--muted)}.split{display:grid;grid-template-columns:minmax(0,1.5fr) minmax(310px,.9fr);gap:14px;margin-bottom:14px}.panel{padding:17px;margin-bottom:14px}.panelhead{display:flex;justify-content:space-between;align-items:center;gap:10px;margin-bottom:13px}.panelhead h2{font-size:15px;margin:0}.panelhead p{font-size:11px;color:var(--muted);margin:2px 0 0}.pill{display:inline-block;border:1px solid var(--line);background:#172943;color:var(--muted);border-radius:99px;padding:3px 8px;font-size:10px;white-space:nowrap}.pill.online{color:#8de3c9;border-color:#285b55;background:#102e2d}.pill.offline{color:#ff9cab;border-color:#713a4a;background:#361d29}.pill.suspect{color:#f4d18a;border-color:#6b542c;background:#352b17}.nodegrid{display:grid;grid-template-columns:repeat(auto-fit,minmax(245px,1fr));gap:10px}.node{border:1px solid var(--line);border-radius:11px;background:#0a1628;padding:12px;min-width:0}.nodehead{display:flex;justify-content:space-between;gap:8px;align-items:flex-start}.nodeid{font-weight:700;overflow-wrap:anywhere}.nodeurl{font-size:10px;color:var(--muted);overflow-wrap:anywhere;margin-top:3px}.caps{display:flex;flex-wrap:wrap;gap:5px;margin:10px 0}.cap{background:#1a3453;border:1px solid #2e4c70;color:#c3dbf8;padding:3px 7px;border-radius:6px;font-size:10px}.metrics{display:grid;grid-template-columns:repeat(2,1fr);gap:6px}.metric{background:#132139;padding:7px;border-radius:7px}.metric b{display:block;font-size:12px}.metric span{font-size:10px;color:var(--muted)}.age{font-size:10px;color:var(--muted);margin-top:8px}.formgrid{display:grid;grid-template-columns:1fr 1fr;gap:10px}.field{display:flex;flex-direction:column;gap:5px;margin-bottom:10px}.field label{font-size:11px;color:#c8d8ed}.field input,.field textarea,.field select{width:100%;background:#0a172a;border:1px solid #2c4568;border-radius:8px;color:var(--text);padding:9px 10px;outline:none}.field textarea{min-height:100px;resize:vertical}.field input:focus,.field textarea:focus,.field select:focus{border-color:var(--cyan)}.field small{color:var(--muted);font-size:10px}.workbench{display:grid;grid-template-columns:minmax(0,1.25fr) minmax(300px,.75fr);gap:14px}.workpanel{background:#101d31;border:1px solid var(--line);border-radius:12px;padding:15px}.chips{display:flex;gap:7px;flex-wrap:wrap;margin:8px 0 12px}.chip{font-size:10px;border:1px solid #315174;color:#c6dcf7;background:#172d49;padding:5px 9px;border-radius:99px}.capability-list{display:grid;grid-template-columns:repeat(2,1fr);gap:8px}.capability{padding:10px;border:1px solid var(--line);border-radius:9px;background:#0c192b}.capability b{font-size:12px}.capability p{font-size:10px;color:var(--muted);margin:3px 0 0}.unsupported{color:#ffb4c0}.resultbox{display:none;border:1px solid #2f5a62;background:#0d292d;border-radius:10px;padding:13px;margin-top:13px}.resultbox.show{display:block}.resultbox h3{margin:0 0 7px;font-size:13px}.resulttext{white-space:pre-wrap;overflow-wrap:anywhere;max-height:500px;overflow:auto;font:12px/1.6 Consolas,monospace;color:#d6f5eb}.live-run{margin-top:15px;padding:16px;background:linear-gradient(145deg,#102b38,#0e1d30);border-color:#2d6870}.live-run-head{display:flex;align-items:flex-start;justify-content:space-between;gap:15px}.live-run-head h3{font-size:15px;margin:0 0 4px}.live-stage-grid{display:grid;grid-template-columns:repeat(auto-fit,minmax(210px,1fr));gap:9px;margin-top:14px}.live-stage{border:1px solid var(--line);background:#0b1729;border-radius:10px;padding:12px}.live-stage-top{display:flex;justify-content:space-between;gap:8px;align-items:center}.live-stage-name{font-weight:700}.live-stage-worker{font-size:11px;color:var(--cyan);margin-top:7px}.live-stage-output{margin-top:9px;border-top:1px solid #263853;padding-top:8px}.live-final{display:none;margin-top:14px;padding:14px;border:1px solid #326d60;background:#0b2928;border-radius:10px}.live-final.show{display:block}.live-final h4{margin:0 0 8px;font-size:14px;color:#9ee9ce}.output-section{margin-top:8px}.output-label{font-size:10px;text-transform:uppercase;letter-spacing:.8px;color:#8fb1ce;margin-bottom:5px}.output-prose{font:13px/1.7 Inter,Segoe UI,Arial,sans-serif;white-space:pre-wrap;overflow-wrap:anywhere;color:#e3efff}.output-bullets{margin:4px 0 4px 18px;padding:0;font:13px/1.7 Inter,Segoe UI,Arial,sans-serif}.output-bullets li{padding:2px 0}.output-items{display:grid;gap:6px}.output-item{padding:8px 10px;border:1px solid #263e5d;background:#101f34;border-radius:8px;font-size:12px}.live-run-actions{display:flex;align-items:center;gap:12px;flex-wrap:wrap;margin-top:14px}.live-log{margin-top:12px;color:var(--muted);font-size:11px}.live-log summary{cursor:pointer}.live-log .code{max-height:260px;overflow:auto}.preview-cell{max-width:360px;min-width:220px;color:#c4d4e9;line-height:1.5}
.recent-activity-list{display:grid;gap:9px}
.recent-card{display:grid;grid-template-columns:minmax(250px,1.7fr) 92px minmax(130px,.9fr) minmax(150px,1fr) 72px;gap:7px 14px;align-items:center;padding:12px 13px;border:1px solid #263b59;border-radius:10px;background:#0c192b;cursor:pointer;min-width:0;transition:border-color .15s,background .15s}
.recent-card:hover,.recent-card:focus{border-color:#4a86a9;background:#12243b;outline:none}
.recent-workflow{min-width:0}.recent-workflow b{display:block;overflow-wrap:anywhere;font-size:11px}.recent-workflow small{display:block;color:var(--muted);font-size:10px;margin-top:2px;overflow-wrap:anywhere}
.recent-progress{display:flex;align-items:center;gap:7px;min-width:0}.recent-progress .bar{width:68px;flex:0 0 68px}.recent-progress small,.recent-time,.recent-duration{font-size:10px;color:var(--muted);white-space:nowrap}
.recent-preview{grid-column:1/-1;display:grid;grid-template-columns:62px minmax(0,1fr);gap:9px;align-items:start;padding-top:7px;border-top:1px solid #21344e;color:#c6d6e9;font-size:11px;line-height:1.55;min-width:0}
.recent-preview-label{font-size:9px;letter-spacing:.7px;text-transform:uppercase;color:#7e9ab8;padding-top:1px}.recent-preview-text{overflow-wrap:anywhere;display:-webkit-box;-webkit-line-clamp:2;-webkit-box-orient:vertical;overflow:hidden}
.quality-warning{padding:10px 12px;margin:0 0 10px;border:1px solid #80632f;border-radius:8px;background:#302716;color:#f3dca8;font-size:11px;line-height:1.5}
.quality-warning b{display:block;margin-bottom:3px;color:#ffe4a6}.quality-warning ul{margin:4px 0 0 17px;padding:0}.quality-warning li{margin:2px 0}.quality-flag{display:inline-block;margin-top:4px;padding:2px 6px;border-radius:5px;background:#3a301d;color:#f1d28e;font-size:9px}
@media(max-width:1050px){.recent-card{grid-template-columns:minmax(200px,1.4fr) 82px minmax(120px,1fr);}.recent-time{grid-column:2}.recent-duration{grid-column:3}.recent-preview{grid-column:1/-1}}
@media(max-width:620px){.recent-card{grid-template-columns:minmax(0,1fr) auto;gap:7px}.recent-status{grid-column:2;grid-row:1}.recent-progress,.recent-time,.recent-duration{grid-column:auto}.recent-preview{grid-column:1/-1}}
.result-copy{margin-top:7px;display:flex;gap:8px;flex-wrap:wrap}.history-output{margin-top:8px}.history-output .output{max-height:280px}.status.deferred,.status.superseded{color:var(--yellow)}.tablewrap{overflow:auto}table{width:100%;border-collapse:collapse;min-width:700px}th{text-align:left;color:var(--muted);font-size:10px;text-transform:uppercase;letter-spacing:.7px;padding:9px;border-bottom:1px solid var(--line)}td{padding:10px 9px;border-bottom:1px solid #263853;font-size:11px}tr.clickable{cursor:pointer}tr.clickable:hover{background:#1a2d49}tr.selected{background:#1c3454}.status{font-weight:700;font-size:10px}.status.completed{color:var(--green)}.status.running{color:var(--cyan)}.status.failed,.status.partial{color:var(--red)}.status.pending{color:var(--muted)}.bar{width:88px;height:5px;background:#263750;border-radius:9px;overflow:hidden;display:inline-block;vertical-align:middle}.bar i{display:block;height:100%;background:linear-gradient(90deg,#40c9dd,#42d7a4)}.detail{display:none;border-top:1px solid var(--line);margin-top:14px;padding-top:13px}.detail.show{display:block}.stagegrid{display:grid;grid-template-columns:repeat(auto-fit,minmax(265px,1fr));gap:9px}.stage{border:1px solid var(--line);background:#0b1729;padding:12px;border-radius:10px}.stage h3{font-size:12px;margin:0}.output{margin-top:9px;padding:10px;background:#071321;border:1px solid #213a57;border-radius:8px;white-space:pre-wrap;overflow-wrap:anywhere;max-height:350px;overflow:auto;font:11px/1.6 Consolas,monospace}.attempt{border-top:1px solid #253954;margin-top:9px;padding-top:8px;font-size:10px}.trace{margin-top:7px;padding:8px;background:#0a1424;border-radius:7px;white-space:pre-wrap;font:10px/1.5 Consolas,monospace;color:#b8c9df}.two{display:grid;grid-template-columns:1fr 1fr;gap:12px}.steps{counter-reset:step;display:grid;gap:9px}.step{counter-increment:step;padding:11px 11px 11px 42px;border:1px solid var(--line);background:#0d1a2c;border-radius:9px;position:relative;font-size:11px}.step:before{content:counter(step);position:absolute;left:12px;top:10px;width:21px;height:21px;display:grid;place-items:center;border-radius:50%;background:#1a3b5d;color:var(--cyan);font-weight:700}.code{background:#071321;border:1px solid #243b59;padding:10px;border-radius:8px;white-space:pre-wrap;overflow-wrap:anywhere;font:11px/1.55 Consolas,monospace;color:#c9e0ff}.mutedbox{border:1px dashed #39516f;padding:12px;border-radius:9px;color:var(--muted);font-size:11px}.analyticsgrid{display:grid;grid-template-columns:repeat(auto-fit,minmax(230px,1fr));gap:10px}.empty{padding:20px;color:var(--muted);text-align:center;font-size:11px}.footer{text-align:center;color:#657b99;font-size:10px;padding:15px}

.viz-panel{margin-top:14px}.viz-head{display:flex;justify-content:space-between;align-items:flex-start;gap:12px;margin-bottom:12px}.viz-head h3{margin:0;font-size:13px}.viz-head p{margin:3px 0 0;color:var(--muted);font-size:10px}.viz-canvas{overflow:auto;border:1px solid #223a58;border-radius:10px;background:linear-gradient(180deg,#0a1729,#0a1423);padding:8px}.dag-svg{display:block;max-width:none}.dag-edge{fill:none;stroke:#547495;stroke-width:2;opacity:.8}.dag-node{stroke-width:1.4}.dag-node.completed{fill:#10352f;stroke:#2c8b70}.dag-node.running{fill:#103542;stroke:#3197ad}.dag-node.failed,.dag-node.partial{fill:#3c202d;stroke:#a14b61}.dag-node.pending{fill:#14243a;stroke:#49617e}.dag-node.deferred,.dag-node.superseded,.dag-node.expired{fill:#382d19;stroke:#9a7836}.dag-title{fill:#eaf3ff;font-size:12px;font-weight:700}.dag-type{fill:#9cb3d0;font-size:10px}.dag-status{fill:#c8dcf3;font-size:9px}.dag-worker{fill:#6bd9e5;font-size:9px}.dag-meta{fill:#8ea6c5;font-size:8px}.dag-start{fill:#193d48;stroke:#4ba3ad}.dag-end{fill:#203b32;stroke:#48aa83}.dag-end-text{fill:#d8f9e9;font-size:11px;font-weight:700}.dag-legend,.timeline-legend{display:flex;gap:12px;flex-wrap:wrap;margin-top:10px;color:var(--muted);font-size:10px}.legend-item{display:inline-flex;align-items:center;gap:5px}.legend-dot{width:8px;height:8px;border-radius:50%;display:inline-block}.timeline-shell{border:1px solid #223a58;border-radius:10px;background:#0a1729;padding:12px;overflow:auto}.timeline-axis,.timeline-row{display:grid;grid-template-columns:minmax(150px,190px) minmax(420px,1fr);gap:12px;align-items:center}.timeline-axis{margin-bottom:8px}.timeline-ticks{display:flex;justify-content:space-between;color:#8299b7;font-size:9px;border-bottom:1px solid #314966;padding-bottom:5px}.timeline-row{min-height:48px;border-top:1px solid #1b304a;padding:7px 0}.timeline-label{min-width:0}.timeline-label b{display:block;color:#e0ecfb;font-size:10px;overflow-wrap:anywhere}.timeline-label span{display:block;color:var(--muted);font-size:9px;overflow-wrap:anywhere}.timeline-track{height:24px;position:relative;background:repeating-linear-gradient(90deg,#111f33 0,#111f33 calc(25% - 1px),#263c59 calc(25% - 1px),#263c59 25%);border-radius:5px;overflow:visible}.timeline-bar{position:absolute;top:4px;height:16px;min-width:4px;border-radius:4px;background:#4c85b9;border:1px solid #82b6e9;box-shadow:0 1px 5px #0005}.timeline-bar.accepted{background:#17664f;border-color:#4bd0a2}.timeline-bar.deferred{background:#70551e;border-color:#d8b55f}.timeline-bar.failed,.timeline-bar.expired{background:#773448;border-color:#ef8095}.timeline-bar.superseded{background:#625026;border-color:#d9b764}.timeline-bar.running,.timeline-bar.dispatched{background:#155c79;border-color:#5bd4e8}.timeline-bar-label{position:absolute;left:5px;top:-1px;color:#f1f7ff;font-size:9px;white-space:nowrap;line-height:15px}.lease-marker{position:absolute;top:-3px;height:30px;border-left:2px dashed #e8c56c;z-index:2}.lease-marker:after{content:'L';position:absolute;top:-2px;left:2px;color:#f3d68e;font-size:8px;font-weight:700}.timeline-empty{padding:17px;text-align:center;color:var(--muted);font-size:11px}.timeline-foot{color:var(--muted);font-size:9px;margin-top:9px}.viz-metrics{display:flex;gap:7px;flex-wrap:wrap;margin:0 0 10px}.viz-metric{padding:5px 8px;background:#13243a;border:1px solid #2a4361;border-radius:7px;color:#b9cce5;font-size:10px}
@media(max-width:760px){.timeline-axis,.timeline-row{grid-template-columns:130px minmax(420px,1fr)}.viz-head{display:block}.dag-legend,.timeline-legend{gap:8px}}
@media(max-width:1000px){.split,.workbench{grid-template-columns:1fr}}@media(max-width:700px){.shell{padding:16px 12px 35px}.stats{grid-template-columns:repeat(2,1fr)}.formgrid,.two{grid-template-columns:1fr}.top{align-items:flex-start}.topright{flex-wrap:wrap;justify-content:flex-end}}

/* Live cluster topology and evidence-backed analytics */
.topology-shell{overflow:auto;border:1px solid #263b59;border-radius:12px;background:radial-gradient(ellipse at 50% 42%,#132842 0,#0a1526 68%);padding:8px;margin-bottom:12px}
.topology-svg{display:block;width:100%;min-width:760px;height:auto}
.topology-link{fill:none;stroke:#416487;stroke-width:2.2;opacity:.85}
.topology-link.offline{stroke:#754454;stroke-dasharray:6 6;opacity:.7}
.topology-hub{fill:#162e4a;stroke:#63c9df;stroke-width:2}
.topology-hub-title{fill:#eff8ff;font-size:17px;font-weight:800;text-anchor:middle}
.topology-hub-sub{fill:#a9c1db;font-size:11px;text-anchor:middle}
.topology-card{fill:#10213a;stroke:#426184;stroke-width:1.5}
.topology-card.online{stroke:#3ac7a0}.topology-card.suspect{stroke:#d9ad54}.topology-card.offline{stroke:#ad536d;stroke-dasharray:5 4}
.topology-node-title{fill:#edf5ff;font-size:13px;font-weight:750}
.topology-node-meta{fill:#a9bed8;font-size:10px}
.topology-node-status{font-size:10px;font-weight:750;text-anchor:end}
.topology-node-status.online{fill:#67dfb7}.topology-node-status.suspect{fill:#f0cd7c}.topology-node-status.offline{fill:#ff9cac}
.topology-legend{display:flex;gap:14px;flex-wrap:wrap;padding:4px 8px 8px;color:var(--muted);font-size:10px}
.topology-legend i{display:inline-block;width:8px;height:8px;border-radius:50%;margin-right:5px}
.perf-kpis{display:grid;grid-template-columns:repeat(4,minmax(0,1fr));gap:10px;margin-bottom:14px}
.perf-kpi{padding:13px 15px;border:1px solid var(--line);border-radius:11px;background:linear-gradient(155deg,#172943,#101c30)}
.perf-kpi b{display:block;font-size:23px;letter-spacing:-.4px}.perf-kpi span{display:block;color:var(--muted);font-size:10px;text-transform:uppercase;letter-spacing:.7px}.perf-kpi small{color:var(--muted);font-size:10px}
.analytics-layout{display:grid;grid-template-columns:minmax(0,1.2fr) minmax(300px,.8fr);gap:14px}
.chart-panel{border:1px solid var(--line);border-radius:12px;background:#101d31;padding:15px;min-width:0;margin-bottom:14px}
.chart-panel h3{font-size:13px;margin:0 0 3px}.chart-panel>p{font-size:10px;color:var(--muted);margin:0 0 13px}
.metric-chart{display:grid;gap:11px}.metric-chart-row{display:grid;grid-template-columns:minmax(110px,190px) minmax(90px,1fr) 145px;gap:10px;align-items:center}
.metric-chart-label{min-width:0}.metric-chart-label b{display:block;font-size:11px;overflow-wrap:anywhere}.metric-chart-label small{display:block;color:var(--muted);font-size:9px}
.metric-chart-track{height:10px;border-radius:20px;background:#263a55;overflow:hidden}.metric-chart-bar{height:100%;border-radius:20px;background:linear-gradient(90deg,#268baa,#4bd4b1);min-width:2px}
.metric-chart-value{text-align:right;color:#d7e6f7;font-size:10px;white-space:nowrap}
.activity-chart{display:flex;align-items:flex-end;gap:8px;height:190px;padding:12px 4px 0;border-bottom:1px solid #36506e}
.activity-column{flex:1;min-width:14px;height:100%;display:flex;flex-direction:column;justify-content:flex-end;align-items:center;gap:6px}
.activity-stack{height:145px;width:min(100%,38px);display:flex;flex-direction:column;justify-content:flex-end;background:#192b44;border-radius:5px 5px 0 0;overflow:hidden}
.activity-completed{background:linear-gradient(180deg,#4ad3ae,#237f77);width:100%}.activity-other{background:#a45b75;width:100%}
.activity-date{font-size:9px;color:var(--muted);white-space:nowrap;transform:rotate(-28deg);transform-origin:top center;margin-top:4px}
.chart-legend{display:flex;gap:13px;flex-wrap:wrap;color:var(--muted);font-size:10px;margin-top:10px}
.chart-legend i{display:inline-block;width:8px;height:8px;border-radius:2px;margin-right:5px}
.outcome-list{display:grid;gap:8px}.outcome-row{display:grid;grid-template-columns:100px 1fr 42px;gap:8px;align-items:center;font-size:10px}.outcome-track{height:8px;background:#263a55;border-radius:20px;overflow:hidden}.outcome-fill{height:100%;border-radius:20px;background:#408caa}.outcome-fill.completed{background:#37b58e}.outcome-fill.failed,.outcome-fill.partial{background:#b45a73}.outcome-fill.deferred,.outcome-fill.superseded,.outcome-fill.expired{background:#c49a4d}
.s6-chart{display:grid;gap:9px}.s6-row{display:grid;grid-template-columns:48px 1fr 132px;gap:10px;align-items:center;font-size:11px}.s6-track{height:12px;background:#263a55;border-radius:20px;overflow:hidden}.s6-fill{height:100%;border-radius:20px;background:linear-gradient(90deg,#3e8dad,#52d2ad)}
.analytics-note{padding:10px 12px;border:1px dashed #425b78;border-radius:9px;color:var(--muted);font-size:10px;line-height:1.55;margin-top:10px}
@media(max-width:900px){.analytics-layout{grid-template-columns:1fr}.perf-kpis{grid-template-columns:repeat(2,minmax(0,1fr))}.metric-chart-row{grid-template-columns:120px minmax(60px,1fr) 115px}}
@media(max-width:600px){.perf-kpis{grid-template-columns:1fr 1fr}.metric-chart-row{grid-template-columns:1fr 90px}.metric-chart-track{grid-column:1/-1;grid-row:2}.metric-chart-value{grid-column:2;grid-row:1}}


.resource-snapshot-grid{display:grid;grid-template-columns:repeat(auto-fit,minmax(190px,1fr));gap:9px}
.resource-snapshot{border:1px solid #2b4262;background:#0b192b;border-radius:9px;padding:10px}
.resource-snapshot h4{font-size:11px;margin:0 0 8px;overflow-wrap:anywhere}
.resource-line{display:grid;grid-template-columns:68px 1fr 52px;gap:6px;align-items:center;font-size:9px;color:var(--muted);margin:7px 0}
.resource-track{height:7px;background:#263a55;border-radius:20px;overflow:hidden}.resource-fill{height:100%;border-radius:20px;background:linear-gradient(90deg,#277f9f,#43c6a2)}
.resource-line b{text-align:right;color:#dceafb;font-size:10px}


.onboard-grid{display:grid;grid-template-columns:minmax(0,1.1fr) minmax(280px,.9fr);gap:16px;align-items:start}
.onboard-progress{white-space:pre-wrap;border:1px solid var(--line);background:#091729;border-radius:9px;padding:11px;margin-top:12px;color:var(--muted);font-size:11px;line-height:1.65;min-height:58px}
.onboard-progress .ok{color:var(--green)}.onboard-progress .bad{color:#ef8499}.onboard-progress .active{color:var(--cyan)}
@media(max-width:850px){.onboard-grid{grid-template-columns:1fr}}
</style></head><body><div class="shell">
<header class="top"><div class="brand"><div class="logo">M</div><div><h1>MeshBrain <span style="color:var(--cyan);font-weight:500">Control Center</span></h1><p>Heterogeneous edge-computing fabric · Local operator console</p></div></div><div class="topright"><span class="live"><i class="dot"></i>LIVE CLUSTER</span><span id="updated">Connecting…</span><button class="btn" id="refresh">Refresh</button></div></header>
<nav class="nav"><button class="active" data-view="overview">Overview</button><button data-view="workbench">Task Workbench</button><button data-view="fleet">Device Fleet</button><button data-view="workflows">Workflows & Results</button><button data-view="analytics">Performance</button></nav>
<div id="notice" class="notice"></div>
<section id="view-overview" class="view active"><div class="stats"><div class="stat"><div class="label">Online devices</div><div class="value" id="onlineStat">—</div><div class="hint" id="nodeHint">Discovering cluster</div></div><div class="stat"><div class="label">Active workflows</div><div class="value" id="activeStat">—</div><div class="hint">Currently running</div></div><div class="stat"><div class="label">Completed workflows</div><div class="value" id="completedStat">—</div><div class="hint">Recent execution history</div></div><div class="stat"><div class="label">Partial / failed</div><div class="value" id="failedStat">—</div><div class="hint">Requires operator attention</div></div></div>
<div class="split"><div class="panel"><div class="panelhead"><div><h2>Cluster topology</h2><p>Live membership, worker capabilities and telemetry freshness</p></div><span class="pill" id="nodeCount">0 nodes</span></div><div id="clusterTopology" class="topology-shell"><div class="empty">Waiting for live topology…</div></div><div class="topology-legend"><span><i style="background:#3ac7a0"></i>Online</span><span><i style="background:#d9ad54"></i>Suspect</span><span><i style="background:#ad536d"></i>Offline</span><span>Lines represent coordinator membership, not data-transfer volume.</span></div><div class="nodegrid" id="nodes"><div class="empty">Waiting for cluster snapshot…</div></div></div><div class="panel"><div class="panelhead"><div><h2>Available operations</h2><p>Derived from currently online worker capabilities</p></div></div><div class="capability-list" id="capabilities"><div class="empty">Discovering capabilities…</div></div><div style="margin-top:12px"><button class="btn primary" onclick="showView('workbench')">Open Task Workbench →</button></div></div></div>
<div class="panel"><div class="panelhead"><div><h2>Recent activity</h2><p>Latest workflow executions across the cluster</p></div><button class="btn" onclick="showView('workflows')">All workflows →</button></div><div id="recentJobs" class="recent-activity-list" aria-live="polite"></div></div></section>
<section id="view-workbench" class="view"><div class="panel"><div class="panelhead"><div><h2>Task Workbench</h2><p>Describe the task in plain language, attach a file or paste text. MeshBrain checks the request against live worker capabilities.</p></div><span class="pill">Capability-aware routing</span></div><div class="workbench"><div class="workpanel"><form id="taskForm"><div class="field"><label for="taskPrompt">What do you want MeshBrain to do?</label><textarea id="taskPrompt" name="prompt" placeholder="Examples: Summarize this image. Extract all text from this screenshot. Summarize the following notes. Classify this image."></textarea><small>A deterministic, explainable router selects a typed workflow. The local LLM executes only inside an eligible LLM stage.</small></div><div class="field"><label for="operation">Operation</label><select id="operation" name="operation"><option value="auto">Auto-detect from my request</option><option value="summarize_text">Summarize text</option><option value="ocr_image">Extract text from image (OCR)</option><option value="batch_ocr">Batch document OCR (distribute across workers)</option><option value="summarize_image">Extract and summarize image</option><option value="classify_image">Classify image (MobileNetV2)</option><option value="multimodal_image">Multimodal image analysis (OCR + vision + summary)</option><option value="local_chat">Local AI chat (LLM-capable workers)</option><option value="code_generation">Code generation (LLM-capable workers)</option><option value="document_qa">Document Q&amp;A (OCR/text + LLM worker)</option></select></div><div class="field"><label for="codeLanguage">Code language (used for Code generation)</label><select id="codeLanguage"><option value="python">Python</option><option value="javascript">JavaScript</option><option value="typescript">TypeScript</option><option value="java">Java</option><option value="cpp">C++</option><option value="c">C</option><option value="csharp">C#</option><option value="go">Go</option><option value="rust">Rust</option><option value="sql">SQL</option><option value="bash">Bash</option></select></div><div class="field"><label for="taskFile">Attach image or text file (optional)</label><input id="taskFile" type="file" multiple accept=".jpg,.jpeg,.png,.bmp,.tif,.tiff,.txt,.md,.csv"><small>Batch OCR accepts 2–5 images (8 MB each). Other operations use one attachment. Text: TXT/MD/CSV.</small></div><div class="field"><label for="taskContent">Or paste text to process</label><textarea id="taskContent" name="content" placeholder="Paste source text for summarization or Document Q&amp;A. Chat and code requests go in the task description."></textarea></div><div class="chips"><span class="chip">OCR</span><span class="chip">Text summarization</span><span class="chip">Image classification</span><span class="chip">Multimodal OCR + vision + LLM</span><span class="chip">Document Q&amp;A</span><span class="chip">Local chat</span><span class="chip">Code generation</span></div><div style="display:flex;gap:8px;flex-wrap:wrap"><button type="button" class="btn" id="previewTask">Check request</button><button type="submit" class="btn primary" id="runTask">Run on MeshBrain</button></div><div id="taskDecision" class="mutedbox" style="margin-top:12px">Describe your task and select a file or paste text. Use “Check request” before execution to see the inferred operation and required worker capabilities.</div></form></div><div class="workpanel"><h3 style="margin:0 0 10px;font-size:13px">What MeshBrain can execute today</h3><div class="capability-list"><div class="capability"><b>Text summarization</b><p>Summarize pasted text or TXT/MD/CSV files using an online LLM worker.</p></div><div class="capability"><b>Image OCR</b><p>Extract printed text from an image using an OCR-capable worker.</p></div><div class="capability"><b>Batch document OCR</b><p>Turn 2–5 images into independent OCR stages, execute them across available workers in parallel, then consolidate the extracted text.</p></div><div class="capability"><b>Image summarization</b><p>OCR first, then summarize the extracted content using an LLM worker.</p></div><div class="capability"><b>Image classification</b><p>MobileNetV2 ImageNet classification when a vision worker is online. This is classification, not object detection.</p></div><div class="capability"><b>Multimodal analysis</b><p>OCR and vision execute as parallel DAG branches, then an LLM summarizes their combined context.</p></div><div class="capability"><b>Document Q&amp;A</b><p>OCR or read a text document, then answer using only its contents. The LLM stage runs on an online worker advertising <code>llm</code>; worker-specific input limits apply.</p></div><div class="capability"><b>Local chat</b><p>Short conversational requests routed to an online worker advertising the generic <code>llm</code> capability. Smaller workers may have tighter input and output limits.</p></div><div class="capability"><b>Code generation</b><p>Generate small code drafts. MeshBrain does not execute generated code.</p></div></div><div class="mutedbox" style="margin-top:12px"><b>Not supported yet:</b> object detection, PDF/DOCX parsing, translation and arbitrary structured extraction. The configured small local model can make mistakes; review its output.</div></div></div><div id="submissionResult" class="resultbox live-run"><div class="live-run-head"><div><h3 id="submissionTitle">Workflow result</h3><div id="submissionBody" class="sub">Waiting for task submission…</div></div><span id="runStateBadge" class="pill">not started</span></div><div id="liveRunStages" class="live-stage-grid"><div class="empty">Stages will appear when the workflow is registered.</div></div><div class="panel viz-panel"><div class="viz-head"><div><h3>Workflow DAG</h3><p>Stage dependencies and actual worker placement</p></div><span class="pill">Live graph</span></div><div id="liveRunDag" class="viz-canvas"><div class="empty">Waiting for workflow plan…</div></div></div><div class="panel viz-panel"><div class="viz-head"><div><h3>Execution timeline</h3><p>Dispatched attempts, elapsed execution and lease deadlines</p></div><span class="pill">Live timing</span></div><div id="liveRunTimeline" class="timeline-shell"><div class="timeline-empty">Waiting for execution attempts…</div></div></div><div id="liveRunFinal" class="live-final"></div><div class="live-run-actions"><button type="button" class="btn" id="openHistory" disabled>Open full workflow details →</button><span id="liveRunMeta" class="sub"></span></div><details class="live-log"><summary>Live engine log</summary><pre id="liveRunLog" class="code">The engine log will appear here.</pre></details></div></div></section>
<section id="view-fleet" class="view">
<div class="panel"><div class="panelhead"><div><h2>Device Fleet</h2><p>Every registered node is listed dynamically. Devices join through the existing MeshBrain membership protocol.</p></div><span id="fleetCount" class="pill">0 devices</span></div><div class="nodegrid" id="fleetNodes"></div></div>
<div class="panel"><div class="panelhead"><div><h2>Automated worker onboarding</h2><p>Deploy a worker over the SSH connection already managed by MeshBrain Launcher. No manual file-by-file transfer.</p></div><span class="pill">Launcher integration</span></div>
<div class="onboard-grid">
  <div>
    <div class="field"><label for="savedLauncherConnection">Reuse a saved Launcher SSH connection (optional)</label><select id="savedLauncherConnection"><option value="">Enter a new device connection below</option></select><small>Saved remote targets are read from launcher/launcher_profile.json. Only host, username, port and remote folder are used; no passwords or keys are exposed.</small></div>
    <div class="field"><label for="onboardPlatform">Device platform</label><select id="onboardPlatform"><option value="android">Android / Termux</option><option value="windows">Windows PC</option></select></div>
    <div class="field"><label for="newNodeId">Unique MeshBrain node ID</label><input id="newNodeId" value="android-ocr-03" maxlength="32"></div>
    <div class="formgrid">
      <div class="field"><label for="onboardHost">Device IP / hostname</label><input id="onboardHost" placeholder="Device LAN or VPN address"></div>
      <div class="field"><label for="onboardSshUser">SSH username</label><input id="onboardSshUser" placeholder="Termux: u0_a... · Windows: account"></div>
    </div>
    <div class="formgrid">
      <div class="field"><label for="onboardSshPort">SSH port</label><input id="onboardSshPort" type="number" min="1" max="65535" value="8022"></div>
      <div class="field"><label for="newWorkerPort">MeshBrain worker port</label><input id="newWorkerPort" type="number" min="1" max="65535" value="5001"></div>
    </div>
    <div class="field"><label for="onboardRemoteDir">Remote installation folder</label><input id="onboardRemoteDir" value="~/meshbrain_worker"></div>
    <div class="field"><label>Coordinator discovery</label><input value="auto (mDNS on the same LAN)" disabled><small>The worker uses the existing coordinator discovery protocol. No coordinator IP is required for same-LAN onboarding.</small></div>
    <div style="display:flex;gap:8px;flex-wrap:wrap"><button type="button" class="btn" id="bootstrapSshWorker">Authorize SSH key (one time)</button><button type="button" class="btn" id="checkSshWorker">Test SSH connection</button><button type="button" class="btn primary" id="deployWorker">Deploy and register worker</button></div>
    <div id="onboardProgress" class="onboard-progress" aria-live="polite">No deployment started.</div>
  </div>
  <div>
    <div class="steps">
      <div class="step">1 · Connect using the saved MeshBrain Launcher SSH key. Passwords are not collected or saved by the Dashboard.</div>
      <div class="step">2 · Detect platform and prepare its runtime. Termux installs Python/Tesseract packages; Windows prepares a virtual environment and required dependencies.</div>
      <div class="step">3 · Transfer the correct worker files and a unique configuration through SCP over SSH. The coordinator token is never returned to the browser.</div>
      <div class="step">4 · Validate transferred Python modules, open a visible worker terminal and start the worker.</div>
      <div class="step">5 · Save the device to the Launcher profile and wait for its real registration in the coordinator.</div>
    </div>
    <div class="mutedbox" style="margin-top:12px"><b>Prerequisites:</b> the target device must have SSHD enabled and be reachable. Use “Authorize SSH key” once; it asks for the device password in a visible PowerShell window and does not save it. For Windows, OpenSSH Server must already be installed and running (one-time Administrator setup on that PC). The Windows deployment attempts supported winget installation for Python/Tesseract when missing. Same-LAN use is recommended; do not expose the current shared-token HTTP transport to the public Internet.</div>
    <details style="margin-top:12px"><summary>Manual bundle fallback and endpoint diagnostics</summary>
      <div class="field" style="margin-top:10px"><label for="coordUrl">Coordinator URL override (advanced only)</label><input id="coordUrl" value="auto"><small>Keep auto for same-LAN mDNS; a URL is only for a private VPN/different subnet.</small></div>
      <div class="field"><label for="advertiseHost">Worker advertised host (optional)</label><input id="advertiseHost" placeholder="auto"></div>
      <button type="button" class="btn" id="downloadBundle">Download Windows worker bundle (.zip)</button>
      <button type="button" class="btn" id="downloadConfig" style="margin-top:7px">Download config template (.json)</button>
      <div class="field" style="margin-top:12px"><label for="probeUrl">Worker base URL</label><input id="probeUrl" placeholder="http://192.168.1.50:5002"></div>
      <button type="button" class="btn" id="probeWorker">Test health and capabilities</button>
      <div id="probeResult" class="mutedbox">No connectivity test performed.</div>
    </details>
  </div>
</div></div></section>
<section id="view-workflows" class="view"><div class="panel"><div class="panelhead"><div><h2>Workflow executions</h2><p>SQLite-backed workflow history. Select a run to inspect stage outputs, attempt history and scheduling decisions.</p></div><span class="pill" id="jobCount">0 jobs</span></div><div class="field"><input id="jobSearch" placeholder="Filter by workflow ID, name or status"></div><div class="tablewrap"><table><thead><tr><th>Workflow</th><th>Status</th><th>Progress</th><th>Stages</th><th>Started</th><th>Duration</th><th>Result preview</th></tr></thead><tbody id="jobs"><tr><td colspan="7" class="empty">No workflows found.</td></tr></tbody></table></div><div id="workflowDetail" class="detail"><div class="panelhead"><div><h2 id="detailTitle">Workflow details</h2><p id="detailSub"></p></div><button class="btn" id="closeDetail">Close</button></div><div id="workflowOutput" class="resultbox show"><h3>Final workflow output</h3><div id="workflowOutputBody" class="resulttext"></div></div><div class="panel viz-panel"><div class="viz-head"><div><h3>Workflow DAG</h3><p>Dependency graph with status and actual node assignment</p></div><span class="pill">Execution plan</span></div><div id="workflowDag" class="viz-canvas"></div></div><div class="panel viz-panel"><div class="viz-head"><div><h3>Attempt timeline</h3><p>Attempt dispatch/finish windows, worker identity and lease deadlines</p></div><span class="pill">Observed events</span></div><div id="workflowTimeline" class="timeline-shell"></div></div><h3 style="font-size:13px;margin-top:16px">DAG stages and accepted results</h3><div class="stagegrid" id="stages"></div><h3 style="font-size:13px;margin-top:16px">Engine execution log</h3><pre class="code" id="workflowLog">Loading execution log…</pre></div></div></section>
<section id="view-analytics" class="view">
<div class="panel"><div class="panelhead"><div><h2>Performance & resource analytics</h2><p>Execution history from SQLite and live resource snapshots from the worker registry. Missing telemetry is shown as unavailable, never estimated.</p></div><span class="pill">Evidence-backed</span></div><div id="perfKpis" class="perf-kpis"><div class="empty">Loading analytics…</div></div></div>
<div class="analytics-layout">
  <div>
    <div class="chart-panel"><h3>Accepted execution latency by worker and task</h3><p>Average and P95 execution time, using accepted attempts with valid execution measurements only.</p><div id="analytics" class="metric-chart"><div class="empty">Loading attempt history…</div></div><div class="analytics-note">Comparisons are split by task type because OCR and LLM inference have different workloads. P95 is a nearest-rank percentile over recorded accepted attempts; it is not a service-level guarantee.</div></div>
    <div class="chart-panel"><h3>Workflow activity</h3><p>Daily workflows from persisted workflow start timestamps.</p><div id="workflowActivity" class="activity-chart"><div class="empty">Loading workflow activity…</div></div><div class="chart-legend"><span><i style="background:#37b58e"></i>Completed</span><span><i style="background:#a45b75"></i>Partial / failed / other</span></div></div>
  </div>
  <div>
    <div class="chart-panel"><h3>Attempt outcomes</h3><p>All persisted attempts, including deferred and fenced attempts.</p><div id="attemptOutcomes" class="outcome-list"><div class="empty">Loading outcome counts…</div></div></div>
    <div class="chart-panel"><h3>Capability distribution</h3><p>Live online workers advertising each executor type.</p><div id="capDistribution" class="capability-list"></div></div>
    <div class="chart-panel"><h3>Live worker resource snapshots</h3><p>Most recent telemetry exposed by online worker registrations. N/A means the worker did not provide a valid measurement.</p><div id="liveResourceMetrics" class="resource-snapshot-grid"><div class="empty">Waiting for live worker telemetry…</div></div></div>
    <div class="chart-panel"><h3>M5 S6 admission benchmark</h3><p>Measured throughput from the retained single-worker concurrency test.</p><div id="s6LoadTest" class="s6-chart"><div class="empty">Checking retained validation report…</div></div><div class="analytics-note" id="s6Note">Values are shown only when the validation report is present on the coordinator.</div></div>
  </div>
</div></section>
<div class="footer">MeshBrain Control Center · Local-only operator interface · Shared-token enrollment is temporary until M9 pairing and mutual authentication</div></div>
<script>
const $ = id => document.getElementById(id);
let state = null;
let selectedWorkflow = null;
let activeLaunch = null;
let localChatHistory = [];
let dagMarkerCount = 0;
let filter = '';

function esc(value) {
  return String(value ?? '').replace(/[&<>"']/g, char => ({
    '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;'
  }[char]));
}
function showNotice(message, isError = false) {
  $('notice').textContent = message;
  $('notice').className = 'notice show' + (isError ? ' error' : '');
}
function clearNotice() { $('notice').className = 'notice'; }
function showView(name) {
  document.querySelectorAll('.view').forEach(node => node.classList.toggle('active', node.id === 'view-' + name));
  document.querySelectorAll('.nav button').forEach(button => button.classList.toggle('active', button.dataset.view === name));
  if (name === 'fleet') renderFleet();
  if (name === 'analytics') loadAnalytics();
}
function fmtTime(value) {
  if (!value) return '—';
  const date = new Date(value);
  return Number.isNaN(date.valueOf()) ? esc(value) : date.toLocaleString();
}
function duration(start, end) {
  if (!start) return '—';
  const seconds = Math.max(0, ((end ? new Date(end) : new Date()).valueOf() - new Date(start).valueOf()) / 1000);
  return seconds < 60 ? seconds.toFixed(1) + 's' : Math.floor(seconds / 60) + 'm ' + Math.round(seconds % 60) + 's';
}
function pill(status) { return `<span class="pill ${esc(status)}">${esc(status || 'unknown')}</span>`; }
function metric(label, value) { return `<div class="metric"><b>${esc(value)}</b><span>${esc(label)}</span></div>`; }

function nodeCard(node) {
  const metrics = node.metrics || {};
  const tasks = node.tasks || [];
  const caps = tasks.map(task => `<span class="cap">${esc(task)}</span>`).join('');
  const cpu = metrics.cpu_utilization_percent ?? metrics.worker_cpu_utilization_percent_device_capacity;
  const model = node.capabilities?.engines?.summarize?.model || node.capabilities?.models?.summary_model?.name || '—';
  return `<article class="node"><div class="nodehead"><div><div class="nodeid">${esc(node.node_id)}</div><div class="nodeurl">${esc(node.base_url || '')}</div></div>${pill(node.status)}</div><div class="caps">${caps || '<span class="cap">No tasks advertised</span>'}</div><div class="sub">Model: ${esc(model)}</div><div class="metrics">${metric('Free RAM', metrics.memory_available_mb == null ? 'N/A' : Math.round(metrics.memory_available_mb) + ' MB')}${metric('Battery', metrics.battery_percent == null ? 'N/A' : metrics.battery_percent + '%')}${metric('CPU', cpu == null ? 'N/A' : Number(cpu).toFixed(1) + '%')}${metric('Incarnation', '#' + (node.incarnation_number ?? '—'))}</div><div class="age">Heartbeat ${node.last_seen_seconds_ago == null ? 'unknown' : Number(node.last_seen_seconds_ago).toFixed(1) + 's'} ago · metrics ${node.metrics_age_seconds == null ? 'unknown' : Number(node.metrics_age_seconds).toFixed(1) + 's'} ago · capabilities ${node.capabilities_age_seconds == null ? 'unknown' : Number(node.capabilities_age_seconds).toFixed(1) + 's'} ago</div></article>`;
}
function renderNodes(nodes) {
  $('nodes').innerHTML = nodes.length ? nodes.map(nodeCard).join('') : '<div class="empty">No nodes registered.</div>';
  $('nodeCount').textContent = nodes.length + ' nodes';
}
function renderFleet() {
  const nodes = state?.nodes || [];
  $('fleetNodes').innerHTML = nodes.length ? nodes.map(nodeCard).join('') : '<div class="empty">No registered workers yet.</div>';
  $('fleetCount').textContent = nodes.length + ' devices';
}
function operations(nodes) {
  const online = nodes.filter(node => node.status === 'online');
  const tasks = new Set(online.flatMap(node => node.tasks || []));
  return [
    {id:'summarize_text',name:'Text summarization',desc:'Summarize pasted text or supported text files.',ok:tasks.has('summarize')},
    {id:'ocr_image',name:'Image OCR',desc:'Extract printed text from image files.',ok:tasks.has('ocr')},
    {id:'summarize_image',name:'Image to summary',desc:'OCR followed by an LLM summary.',ok:tasks.has('ocr') && tasks.has('summarize')},
    {id:'classify_image',name:'Image classification',desc:'MobileNetV2 ImageNet labels; not object detection.',ok:tasks.has('vision')},
    {id:'multimodal_image',name:'Multimodal image analysis',desc:'Parallel OCR + vision, followed by LLM synthesis.',ok:tasks.has('ocr') && tasks.has('vision') && tasks.has('summarize')}
  ];
}
function renderOps(nodes) {
  const list = operations(nodes);
  $('capabilities').innerHTML = list.map(operation => `<div class="capability"><b>${esc(operation.name)} ${operation.ok ? '<span style="color:var(--green)">● Ready</span>' : '<span style="color:var(--red)">● Unavailable</span>'}</b><p>${esc(operation.desc)}</p></div>`).join('');
  $('capDistribution').innerHTML = [...new Set(nodes.flatMap(node => node.tasks || []))].sort().map(task => `<div class="capability"><b>${esc(task)}</b><p>${nodes.filter(node => node.status === 'online' && (node.tasks || []).includes(task)).length} online worker(s)</p></div>`).join('') || '<div class="empty">No capabilities advertised.</div>';
}
function jobRows(jobs, target) {
  const rows = jobs.map(workflow => {
    const percent = workflow.stage_count ? Math.round(workflow.completed_stages / workflow.stage_count * 100) : 0;
    const qualityFlag = (workflow.quality_warnings || []).length ? '<div class="quality-flag">Output quality warning</div>' : '';
    return `<tr class="clickable ${selectedWorkflow === workflow.workflow_id ? 'selected' : ''}" data-id="${esc(workflow.workflow_id)}"><td><b>${esc(workflow.workflow_id)}</b><div class="sub">${esc(workflow.workflow_name || 'workflow')}</div></td><td><span class="status ${esc(workflow.status)}">${esc(workflow.status)}</span></td><td><span class="bar"><i style="width:${percent}%"></i></span> ${percent}%</td><td>${workflow.completed_stages}/${workflow.stage_count}</td><td>${fmtTime(workflow.started_at)}</td><td>${duration(workflow.started_at, workflow.finished_at)}</td><td class="preview-cell">${esc(workflow.result_preview || (workflow.status === 'running' ? 'Executing…' : 'No committed output'))}${qualityFlag}</td></tr>`;
  }).join('');
  target.innerHTML = rows || '<tr><td colspan="7" class="empty">No workflow records.</td></tr>';
  target.querySelectorAll('tr[data-id]').forEach(row => row.addEventListener('click', () => { showView('workflows'); selectWorkflow(row.dataset.id); }));
}
function renderRecentActivity(jobs) {
  const target = $('recentJobs');
  const recent = (jobs || []).slice(0, 6);
  if (!recent.length) {
    target.innerHTML = '<div class="empty">No workflow activity yet. Submit a task from the Workbench to begin.</div>';
    return;
  }
  target.innerHTML = recent.map(workflow => {
    const percent = workflow.stage_count ? Math.round(workflow.completed_stages / workflow.stage_count * 100) : 0;
    const warning = (workflow.quality_warnings || []).length
      ? '<span class="quality-flag">Output quality warning</span>' : '';
    const preview = workflow.result_preview || (workflow.status === 'running' ? 'Executing…' : 'No committed output');
    return `<article class="recent-card" role="button" tabindex="0" data-id="${esc(workflow.workflow_id)}" aria-label="Open workflow ${esc(workflow.workflow_id)}">
      <div class="recent-workflow"><b>${esc(workflow.workflow_id)}</b><small>${esc(workflow.workflow_name || 'workflow')}</small></div>
      <div class="recent-status"><span class="status ${esc(workflow.status)}">${esc(workflow.status)}</span></div>
      <div class="recent-progress"><span class="bar"><i style="width:${percent}%"></i></span><small>${workflow.completed_stages}/${workflow.stage_count} stages</small></div>
      <div class="recent-time">${fmtTime(workflow.started_at)}</div>
      <div class="recent-duration">${duration(workflow.started_at, workflow.finished_at)}</div>
      <div class="recent-preview"><span class="recent-preview-label">Result</span><span class="recent-preview-text">${esc(preview)}${warning}</span></div>
    </article>`;
  }).join('');
  target.querySelectorAll('.recent-card[data-id]').forEach(card => {
    const open = () => { showView('workflows'); selectWorkflow(card.dataset.id); };
    card.addEventListener('click', open);
    card.addEventListener('keydown', event => { if (event.key === 'Enter' || event.key === ' ') { event.preventDefault(); open(); } });
  });
}
function renderJobs(jobs) {
  $('jobCount').textContent = jobs.length + ' jobs';
  const filtered = jobs.filter(workflow => !filter || (workflow.workflow_id + ' ' + workflow.workflow_name + ' ' + workflow.status + ' ' + (workflow.result_preview || '')).toLowerCase().includes(filter));
  jobRows(filtered, $('jobs'));
  renderRecentActivity(jobs);
}

function renderReadableText(value) {
  const text = String(value ?? '');
  const lines = text.split(/\r?\n/);
  const nonEmpty = lines.filter(line => line.trim());
  const bullets = nonEmpty.filter(line => /^\s*([-*•]|\d+[.)])\s+/.test(line));
  if (bullets.length && bullets.length >= Math.ceil(nonEmpty.length * 0.55)) {
    return `<ul class="output-bullets">${bullets.map(line => `<li>${esc(line.replace(/^\s*([-*•]|\d+[.)])\s+/, ''))}</li>`).join('')}</ul>`;
  }
  return `<div class="output-prose">${esc(text).replace(/\r?\n/g, '<br>')}</div>`;
}
function renderOutputValue(value) {
  if (value == null) return '<span class="sub">No output committed.</span>';
  if (typeof value === 'string') return renderReadableText(value);
  if (Array.isArray(value)) {
    if (!value.length) return '<span class="sub">No items returned.</span>';
    if (value.every(item => item && typeof item === 'object')) {
      return `<div class="output-items">${value.map((item, index) => {
        const label = item.label ?? item.class ?? item.name ?? item.id ?? ('Item ' + (index + 1));
        const confidence = item.confidence ?? item.score ?? item.probability;
        const extra = confidence == null ? '' : ` · ${typeof confidence === 'number' ? (confidence <= 1 ? (confidence * 100).toFixed(1) + '%' : confidence.toFixed(1)) : esc(confidence)}`;
        return `<div class="output-item"><b>${esc(label)}</b>${extra}</div>`;
      }).join('')}</div>`;
    }
    return `<ul class="output-bullets">${value.map(item => `<li>${esc(item)}</li>`).join('')}</ul>`;
  }
  if (typeof value === 'object') {
    const entries = Object.entries(value);
    const preferred = ['summary', 'answer', 'text', 'description', 'predictions', 'labels', 'result'];
    entries.sort((a, b) => (preferred.indexOf(a[0]) < 0 ? 999 : preferred.indexOf(a[0])) - (preferred.indexOf(b[0]) < 0 ? 999 : preferred.indexOf(b[0])));
    return entries.map(([key, item]) => `<section class="output-section"><div class="output-label">${esc(key.replace(/_/g, ' '))}</div>${renderOutputValue(item)}</section>`).join('');
  }
  return `<div class="output-prose">${esc(value)}</div>`;
}
function renderQualityWarnings(warnings) {
  if (!Array.isArray(warnings) || !warnings.length) return '';
  return `<div class="quality-warning"><b>Output quality warning</b><ul>${warnings.map(message => `<li>${esc(message)}</li>`).join('')}</ul></div>`;
}
function renderOutputObject(object, heading) {
  if (!object || typeof object !== 'object' || !Object.keys(object).length) return '';
  return `<div class="output-section"><div class="output-label">${esc(heading)}</div>${renderOutputValue(object)}</div>`;
}
function stageWorker(stage) {
  const attempts = stage.attempts || [];
  const active = [...attempts].reverse().find(attempt => ['dispatched', 'running'].includes(attempt.status));
  const latest = active || attempts[attempts.length - 1];
  return latest ? `${latest.node_id} · attempt ${latest.attempt_no} · ${latest.status}` : 'Awaiting scheduler assignment';
}
function renderStageCards(stages) {
  return (stages || []).map(stage => {
    const attempts = stage.attempts || [];
    const output = stage.output_data;
    const attemptHtml = attempts.map(attempt => {
      const decision = attempt.decision || {};
      const reason = decision.reason ? `<div class="trace">${esc(decision.reason)}<br>Policy: ${esc(decision.policy || '—')} · Eligible: ${esc((decision.eligible_workers || []).join(', '))}</div>` : '';
      const metrics = attempt.metrics || {};
      const truncated = metrics.output_truncated === true || String(metrics.finish_reason || '').toLowerCase() === 'length';
      const generation = metrics.generated_tokens != null ? ` · ${esc(metrics.generated_tokens)} generated tokens` : '';
      const warning = truncated ? '<div class="quality-flag">Worker reported output truncation</div>' : '';
      return `<div class="attempt"><b>Attempt ${attempt.attempt_no} · ${esc(attempt.node_id)}</b> · <span class="status ${esc(attempt.status)}">${esc(attempt.status)}${attempt.accepted ? ' · ACCEPTED' : ''}</span><div class="sub">${fmtTime(attempt.dispatched_at)} → ${fmtTime(attempt.finished_at)} · ${attempt.execution_ms == null ? '—' : Math.round(attempt.execution_ms) + ' ms'}${generation} ${attempt.error_code ? '· ' + esc(attempt.error_code) : ''}</div>${warning}${reason}</div>`;
    }).join('');
    return `<article class="stage"><div class="live-stage-top"><span class="live-stage-name">${esc(stage.stage_id)} <span class="sub">(${esc(stage.task_type)})</span></span><span class="status ${esc(stage.status)}">${esc(stage.status)}</span></div><div class="live-stage-worker">${esc(stageWorker(stage))}</div>${stage.output_sha256 ? `<div class="sub">Output SHA-256: ${esc(stage.output_sha256)}</div>` : ''}${output ? `<div class="live-stage-output">${renderOutputObject(output, 'Stage output')}</div>` : ''}${stage.error ? `<div class="unsupported">${esc(stage.error)}</div>` : ''}${attemptHtml || '<div class="sub">No execution attempt recorded yet.</div>'}</article>`;
  }).join('') || '<div class="empty">Waiting for stage records…</div>';
}
function statusColor(status) {
  const value = String(status || 'pending').toLowerCase();
  if (value === 'completed') return 'completed';
  if (value === 'running' || value === 'dispatched') return 'running';
  if (value === 'failed' || value === 'partial') return 'failed';
  if (['deferred', 'superseded', 'expired'].includes(value)) return value;
  return 'pending';
}
function renderDag(visualization) {
  const graph = visualization || {};
  const nodes = graph.nodes || [];
  const edges = graph.edges || [];
  if (!nodes.length) return '<div class="empty">No task graph is available for this workflow.</div>';
  const byId = new Map(nodes.map(node => [node.stage_id, node]));
  const levels = new Map();
  const remaining = new Set(nodes.map(node => node.stage_id));
  for (let pass = 0; pass < nodes.length + 1 && remaining.size; pass++) {
    let progressed = false;
    for (const node of nodes) {
      if (!remaining.has(node.stage_id)) continue;
      const deps = (node.depends_on || []).filter(dep => byId.has(dep));
      if (deps.every(dep => levels.has(dep))) {
        levels.set(node.stage_id, deps.length ? Math.max(...deps.map(dep => levels.get(dep))) + 1 : 0);
        remaining.delete(node.stage_id);
        progressed = true;
      }
    }
    if (!progressed) break;
  }
  for (const id of remaining) levels.set(id, 0);
  const grouped = new Map();
  for (const node of nodes) {
    const level = levels.get(node.stage_id) || 0;
    if (!grouped.has(level)) grouped.set(level, []);
    grouped.get(level).push(node);
  }
  const maxLevel = Math.max(...[...grouped.keys(), 0]);
  const maxRows = Math.max(...[...grouped.values()].map(group => group.length), 1);
  const markerId = 'dagArrow-' + (++dagMarkerCount);
  const nodeW = 218, nodeH = 94, colStep = 292, rowStep = 128, marginX = 34, marginY = 32;
  const width = marginX * 2 + maxLevel * colStep + nodeW;
  const height = marginY * 2 + maxRows * rowStep - (rowStep - nodeH);
  const positions = new Map();
  for (const [level, group] of grouped.entries()) {
    group.forEach((node, index) => positions.set(node.stage_id, {x:marginX + level * colStep, y:marginY + index * rowStep}));
  }
  const paths = edges.map(edge => {
    const from = positions.get(edge.source), to = positions.get(edge.target);
    if (!from || !to) return '';
    const x1 = from.x + nodeW, y1 = from.y + nodeH / 2;
    const x2 = to.x, y2 = to.y + nodeH / 2;
    const curve = Math.max(28, (x2 - x1) * .45);
    return `<path class="dag-edge" d="M ${x1} ${y1} C ${x1 + curve} ${y1}, ${x2 - curve} ${y2}, ${x2} ${y2}" marker-end="url(#${markerId})"/>`;
  }).join('');
  const cards = nodes.map(node => {
    const p = positions.get(node.stage_id);
    const status = statusColor(node.status);
    const worker = node.accepted_worker || node.latest_worker || 'Awaiting assignment';
    const attemptCount = (node.attempts || []).length;
    const accepted = (node.attempts || []).filter(attempt => attempt.accepted).length;
    const workerText = String(worker).length > 31 ? String(worker).slice(0, 28) + '…' : worker;
    const depsText = (node.depends_on || []).length ? 'After: ' + node.depends_on.join(', ') : 'Entry stage';
    return `<g><title>${esc(node.stage_id)} · ${esc(node.task_type)} · ${esc(node.status)} · ${esc(worker)}</title><rect class="dag-node ${status}" x="${p.x}" y="${p.y}" width="${nodeW}" height="${nodeH}" rx="10"/><text class="dag-title" x="${p.x + 13}" y="${p.y + 21}">${esc(node.stage_id)}</text><text class="dag-type" x="${p.x + 13}" y="${p.y + 39}">${esc(node.task_type)} · ${esc(node.status)}</text><text class="dag-worker" x="${p.x + 13}" y="${p.y + 59}">${esc(workerText)}</text><text class="dag-meta" x="${p.x + 13}" y="${p.y + 78}">${attemptCount} attempt(s) · ${accepted} accepted · ${esc(depsText)}</text></g>`;
  }).join('');
  const start = `<g><rect class="dag-start" x="${marginX}" y="8" width="78" height="18" rx="9"/><text class="dag-type" x="${marginX + 39}" y="21" text-anchor="middle">INPUT</text></g>`;
  const endX = marginX + maxLevel * colStep + 66;
  const end = `<g><rect class="dag-end" x="${endX}" y="8" width="92" height="18" rx="9"/><text class="dag-end-text" x="${endX + 46}" y="21" text-anchor="middle">OUTPUT</text></g>`;
  return `<svg class="dag-svg" width="${width}" height="${height}" viewBox="0 0 ${width} ${height}" role="img" aria-label="Workflow directed acyclic graph"><defs><marker id="${markerId}" markerWidth="8" markerHeight="8" refX="6" refY="3" orient="auto"><path d="M0,0 L0,6 L7,3 z" fill="#7896b8"/></marker></defs>${start}${end}${paths}${cards}</svg><div class="dag-legend"><span class="legend-item"><i class="legend-dot" style="background:#2c8b70"></i>Completed</span><span class="legend-item"><i class="legend-dot" style="background:#3197ad"></i>Running</span><span class="legend-item"><i class="legend-dot" style="background:#a14b61"></i>Failed</span><span class="legend-item"><i class="legend-dot" style="background:#9a7836"></i>Deferred / superseded</span><span class="legend-item"><i class="legend-dot" style="background:#49617e"></i>Pending</span></div>`;
}
function shortElapsed(ms) {
  if (!Number.isFinite(ms) || ms < 0) return '—';
  if (ms < 1000) return Math.round(ms) + ' ms';
  return (ms / 1000).toFixed(ms < 10000 ? 1 : 0) + ' s';
}
function renderTimeline(visualization) {
  const timeline = visualization?.timeline || {};
  const attempts = timeline.attempts || [];
  if (!attempts.length) return '<div class="timeline-empty">No dispatch attempts have been recorded yet.</div>';
  const points = [Date.parse(timeline.start_at), Date.parse(timeline.end_at), ...attempts.flatMap(a => [Date.parse(a.dispatched_at), Date.parse(a.finished_at), Date.parse(a.lease_expires_at)])].filter(Number.isFinite);
  if (!points.length) return '<div class="timeline-empty">Attempt timestamps are not available.</div>';
  const start = Math.min(...points);
  const end = Math.max(start + 1000, ...points);
  const span = end - start;
  const leftPct = value => Math.max(0, Math.min(100, ((value - start) / span) * 100));
  const grouped = new Map();
  attempts.forEach(attempt => {
    const key = attempt.stage_id;
    if (!grouped.has(key)) grouped.set(key, []);
    grouped.get(key).push(attempt);
  });
  const ticks = [0,25,50,75,100].map(value => `<span>+${shortElapsed(span * value / 100)}</span>`).join('');
  const rows = [...grouped.entries()].flatMap(([stageId, group]) => group.map(attempt => {
    const d = Date.parse(attempt.dispatched_at);
    const f = Number.isFinite(Date.parse(attempt.finished_at)) ? Date.parse(attempt.finished_at) : end;
    const lease = Date.parse(attempt.lease_expires_at);
    const left = Number.isFinite(d) ? leftPct(d) : 0;
    const right = Number.isFinite(d) ? leftPct(Math.max(d + 80, f)) : left;
    const width = Math.max(.8, right - left);
    const status = statusColor(attempt.status);
    const marker = Number.isFinite(lease) ? `<i class="lease-marker" style="left:${leftPct(lease)}%" title="Lease deadline: ${esc(fmtTime(attempt.lease_expires_at))}"></i>` : '';
    const label = `#${attempt.attempt_no} ${attempt.accepted ? 'accepted' : attempt.status}`;
    const title = `${stageId} · ${attempt.node_id} · ${attempt.status}\nDispatched: ${attempt.dispatched_at || '—'}\nFinished: ${attempt.finished_at || '—'}\nLease: ${attempt.lease_expires_at || '—'}\nExecution: ${attempt.execution_ms == null ? '—' : Math.round(attempt.execution_ms) + ' ms'} · RTT: ${attempt.roundtrip_ms == null ? '—' : Math.round(attempt.roundtrip_ms) + ' ms'}`;
    return `<div class="timeline-row"><div class="timeline-label"><b>${esc(stageId)} · attempt ${attempt.attempt_no}</b><span>${esc(attempt.node_id)} · ${esc(attempt.status)}${attempt.accepted ? ' · WINNER' : ''}</span></div><div class="timeline-track"><div class="timeline-bar ${status}" style="left:${left}%;width:${width}%" title="${esc(title)}"><span class="timeline-bar-label">${esc(label)}</span></div>${marker}</div></div>`;
  })).join('');
  const completed = attempts.filter(a => a.accepted).length;
  const failed = attempts.filter(a => ['failed','expired','superseded'].includes(a.status)).length;
  const totalDuration = Number.isFinite(Date.parse(timeline.end_at)) && Number.isFinite(Date.parse(timeline.start_at)) ? Date.parse(timeline.end_at) - Date.parse(timeline.start_at) : span;
  return `<div class="viz-metrics"><span class="viz-metric">${attempts.length} attempt(s)</span><span class="viz-metric">${completed} accepted</span><span class="viz-metric">${failed} failed / fenced</span><span class="viz-metric">Workflow duration ${shortElapsed(totalDuration)}</span></div><div class="timeline-axis"><span class="timeline-label"><b>Attempt / worker</b></span><div class="timeline-ticks">${ticks}</div></div>${rows}<div class="timeline-legend"><span class="legend-item"><i class="legend-dot" style="background:#17664f"></i>Accepted</span><span class="legend-item"><i class="legend-dot" style="background:#155c79"></i>Running</span><span class="legend-item"><i class="legend-dot" style="background:#70551e"></i>Deferred</span><span class="legend-item"><i class="legend-dot" style="background:#773448"></i>Failed / expired</span><span class="legend-item"><i style="height:15px;border-left:2px dashed #e8c56c"></i>Lease deadline (L)</span></div><div class="timeline-foot">Bars show observed dispatch-to-finish intervals. Dashed lease markers show recorded lease deadlines; they are not execution measurements.</div>`;
}
function renderLiveWorkflow(detail, launch) {
  const workflow = detail.workflow;
  const stages = detail.stages || [];
  const terminal = ['completed', 'partial', 'failed', 'cancelled'].includes(workflow.status);
  $('submissionTitle').textContent = `${workflow.workflow_name || 'Workflow'} · ${workflow.status}`;
  $('submissionBody').textContent = `${workflow.workflow_id} · ${workflow.status.toUpperCase()} · ${stages.filter(stage => stage.status === 'completed').length}/${stages.length} stages completed`;
  $('runStateBadge').textContent = workflow.status;
  $('runStateBadge').className = 'pill ' + workflow.status;
  $('liveRunStages').innerHTML = renderStageCards(stages);
  $('liveRunDag').innerHTML = renderDag(detail.visualization);
  $('liveRunTimeline').innerHTML = renderTimeline(detail.visualization);
  const final = detail.workflow_output || {};
  $('liveRunFinal').innerHTML = renderQualityWarnings(detail.quality_warnings || []) + (Object.keys(final).length ? `<h4>Final result</h4>${renderOutputValue(final)}` : (terminal ? `<h4>${workflow.status === 'partial' ? 'Partial result preserved' : 'No final result'}</h4><div class="output-prose">${esc(workflow.error || 'The workflow finished without a final output.')}</div>` : ''));
  $('liveRunFinal').classList.toggle('show', !!Object.keys(final).length || terminal);
  $('liveRunMeta').textContent = `Started ${fmtTime(workflow.started_at)} · Duration ${duration(workflow.started_at, workflow.finished_at)}`;
  $('liveRunLog').textContent = launch?.log_tail || $('liveRunLog').textContent;
  $('openHistory').disabled = !workflow.workflow_id;
  $('openHistory').dataset.workflowId = workflow.workflow_id;
  return terminal;
}
function renderDetail(detail) {
  $('workflowDetail').classList.add('show');
  $('detailTitle').textContent = detail.workflow.workflow_id;
  $('detailSub').textContent = `${detail.workflow.status} · ${fmtTime(detail.workflow.started_at)} · ${detail.workflow.error || 'No workflow-level error'}`;
  const final = detail.workflow_output || {};
  $('workflowOutputBody').innerHTML = renderQualityWarnings(detail.quality_warnings || []) + (Object.keys(final).length ? renderOutputValue(final) : '<span class="sub">Workflow has not produced a final output yet.</span>');
  $('workflowOutput').classList.toggle('show', !!Object.keys(final).length || ['partial', 'failed'].includes(detail.workflow.status));
  $('stages').innerHTML = renderStageCards(detail.stages || []);
  $('workflowDag').innerHTML = renderDag(detail.visualization);
  $('workflowTimeline').innerHTML = renderTimeline(detail.visualization);
}
async function fetchWorkflowDetail(id) {
  const response = await fetch('/api/dashboard/workflows/' + encodeURIComponent(id), {cache:'no-store'});
  const detail = await response.json();
  if (!response.ok) throw new Error(detail.error || 'Workflow detail failed');
  return detail;
}
async function selectWorkflow(id) {
  selectedWorkflow = id;
  document.querySelectorAll('tr[data-id]').forEach(row => row.classList.toggle('selected', row.dataset.id === id));
  try {
    const detail = await fetchWorkflowDetail(id);
    renderDetail(detail);
    const logResponse = await fetch('/api/dashboard/workflows/' + encodeURIComponent(id) + '/log', {cache:'no-store'});
    const logData = await logResponse.json();
    $('workflowLog').textContent = logData.log || 'No dashboard execution log is linked to this workflow.';
    $('workflowDetail').scrollIntoView({behavior:'smooth', block:'start'});
  } catch (error) {
    showNotice('Could not load workflow: ' + error.message, true);
  }
}
function readNodeMetric(node, key) {
  const metrics = node.metrics || {};
  const capabilities = node.capabilities || {};
  const resources = capabilities.runtime_profile?.resources || {};
  const measured = resources[key];
  if (measured && typeof measured === 'object') {
    if (measured.valid === false || measured.value == null) return null;
    const n = Number(measured.value);
    return Number.isFinite(n) ? n : null;
  }
  const raw = metrics[key];
  if (raw == null || typeof raw === 'boolean') return null;
  const n = Number(raw);
  return Number.isFinite(n) ? n : null;
}
function renderTopology(nodes) {
  const list = Array.isArray(nodes) ? nodes : [];
  if (!list.length) {
    $('clusterTopology').innerHTML = '<div class="empty">No registered workers. The coordinator is waiting for devices to join.</div>';
    return;
  }
  const width = 1100, cardW = 210, cardH = 102;
  let height, positions = [];
  if (list.length <= 6) {
    height = 620;
    const cx = width / 2, cy = 310, rx = 405, ry = 225;
    list.forEach((node, index) => {
      const angle = (-Math.PI / 2) + (2 * Math.PI * index / list.length);
      positions.push({x:cx + Math.cos(angle) * rx - cardW / 2, y:cy + Math.sin(angle) * ry - cardH / 2});
    });
  } else {
    const cols = Math.min(4, Math.ceil(Math.sqrt(list.length)));
    const rows = Math.ceil(list.length / cols);
    height = 225 + rows * 145;
    const gap = (width - cols * cardW) / (cols + 1);
    list.forEach((node, index) => {
      const row = Math.floor(index / cols), col = index % cols;
      positions.push({x:gap + col * (cardW + gap), y:205 + row * 145});
    });
  }
  const hub = {x:width/2 - 112, y:height <= 620 ? 260 : 35, w:224, h:96};
  const links = positions.map((p, index) => {
    const status = String(list[index].status || 'offline').toLowerCase();
    const x1 = hub.x + hub.w/2, y1 = hub.y + hub.h;
    const x2 = p.x + cardW/2, y2 = p.y;
    if (list.length <= 6) return `<path class="topology-link ${esc(status)}" d="M${x1} ${y1} L${x2} ${y2}"/>`;
    const trunkY = 165 + Math.floor(index / Math.min(4, Math.ceil(Math.sqrt(list.length))) ) * 145;
    return `<path class="topology-link ${esc(status)}" d="M${x1} ${y1} V${trunkY} H${x2} V${y2}"/>`;
  }).join('');
  const cards = positions.map((p, index) => {
    const node = list[index], status = String(node.status || 'offline').toLowerCase();
    const tasks = (node.tasks || []).join(' · ') || 'No capabilities';
    const cpu = readNodeMetric(node, 'cpu_utilization_percent');
    const memory = readNodeMetric(node, 'memory_available_mb');
    const battery = readNodeMetric(node, 'battery_percent');
    const metrics = `CPU ${cpu == null ? 'N/A' : cpu.toFixed(0)+'%'}  ·  RAM ${memory == null ? 'N/A' : Math.round(memory)+' MB'}  ·  Battery ${battery == null ? 'N/A' : battery.toFixed(0)+'%'}`;
    const label = String(node.node_id || 'unnamed worker');
    const shortLabel = label.length > 27 ? label.slice(0,24) + '…' : label;
    const age = node.last_seen_seconds_ago == null ? 'heartbeat unknown' : `heartbeat ${Number(node.last_seen_seconds_ago).toFixed(1)}s ago`;
    return `<g><rect class="topology-card ${esc(status)}" x="${p.x}" y="${p.y}" width="${cardW}" height="${cardH}" rx="12"/><text class="topology-node-title" x="${p.x+13}" y="${p.y+23}">${esc(shortLabel)}</text><text class="topology-node-status ${esc(status)}" x="${p.x+cardW-12}" y="${p.y+23}">${esc(status.toUpperCase())}</text><text class="topology-node-meta" x="${p.x+13}" y="${p.y+45}">${esc(tasks.length > 36 ? tasks.slice(0,33)+'…' : tasks)}</text><text class="topology-node-meta" x="${p.x+13}" y="${p.y+66}">${esc(metrics)}</text><text class="topology-node-meta" x="${p.x+13}" y="${p.y+86}">${esc(age)}</text></g>`;
  }).join('');
  $('clusterTopology').innerHTML = `<svg class="topology-svg" viewBox="0 0 ${width} ${height}" role="img" aria-label="Live coordinator and worker membership topology">${links}<g><rect class="topology-hub" x="${hub.x}" y="${hub.y}" width="${hub.w}" height="${hub.h}" rx="15"/><text class="topology-hub-title" x="${width/2}" y="${hub.y+36}">MESHBRAIN</text><text class="topology-hub-sub" x="${width/2}" y="${hub.y+57}">Coordinator · membership & scheduler</text><text class="topology-hub-sub" x="${width/2}" y="${hub.y+76}">HTTP control plane · TCP 8000</text></g>${cards}</svg>`;
}
function renderSummary(snapshot) {
  const nodes = snapshot.nodes || [];
  const workflows = snapshot.workflows || [];
  const online = nodes.filter(node => node.status === 'online').length;
  $('onlineStat').textContent = online + ' / ' + nodes.length;
  $('nodeHint').textContent = nodes.reduce((total, node) => total + (node.tasks || []).length, 0) + ' advertised task capabilities';
  $('activeStat').textContent = workflows.filter(workflow => workflow.status === 'running').length;
  $('completedStat').textContent = workflows.filter(workflow => workflow.status === 'completed').length;
  $('failedStat').textContent = workflows.filter(workflow => ['partial', 'failed'].includes(workflow.status)).length;
  renderNodes(nodes);
  renderTopology(nodes);
  renderOps(nodes);
  renderJobs(workflows);
  $('updated').textContent = 'Updated ' + new Date(snapshot.generated_at).toLocaleTimeString();
  // Keep discovery automatic. A manual URL is an advanced fallback, not required on the LAN.
  if (!$('coordUrl').value) $('coordUrl').value = 'auto';
}
async function refresh() {
  try {
    const response = await fetch('/api/dashboard/snapshot', {cache:'no-store'});
    const snapshot = await response.json();
    if (!response.ok) throw new Error(snapshot.error || 'Snapshot failed');
    state = snapshot;
    renderSummary(snapshot);
    if ($('view-analytics')?.classList.contains('active')) loadAnalytics();
    clearNotice();
  } catch (error) {
    showNotice('Dashboard connection failed: ' + error.message, true);
  }
}
function renderMetricChart(rows) {
  if (!rows?.length) return '<div class="empty">No accepted attempts with execution timings have been recorded.</div>';
  const maximum = Math.max(1, ...rows.map(row => Number(row.avg_execution_ms || 0)));
  return `<div class="metric-chart">${rows.map(row => {
    const value = Number(row.avg_execution_ms || 0), width = Math.max(1, value / maximum * 100);
    const p95 = row.p95_execution_ms == null ? 'P95 unavailable' : `P95 ${Math.round(row.p95_execution_ms)} ms`;
    return `<div class="metric-chart-row"><div class="metric-chart-label"><b>${esc(row.node_id)}</b><small>${esc(row.task_type)} · ${row.accepted} accepted samples</small></div><div class="metric-chart-track"><div class="metric-chart-bar" style="width:${width.toFixed(1)}%"></div></div><div class="metric-chart-value">AVG ${Math.round(value)} ms<br><span class="sub">${p95}</span></div></div>`;
  }).join('')}</div>`;
}
function renderActivityChart(rows) {
  if (!rows?.length) return '<div class="empty">No workflow start history available.</div>';
  const max = Math.max(1, ...rows.map(row => Number(row.total || 0)));
  return rows.map(row => {
    const completed = Number(row.completed || 0), other = Math.max(0, Number(row.total || 0) - completed);
    const completedH = completed / max * 100, otherH = other / max * 100;
    return `<div class="activity-column" title="${esc(row.day)}: ${row.total} workflows, ${completed} completed"><div class="activity-stack"><div class="activity-other" style="height:${otherH}%"></div><div class="activity-completed" style="height:${completedH}%"></div></div><span class="activity-date">${esc(String(row.day).slice(5))}</span></div>`;
  }).join('');
}
function renderCapabilityDistribution(items) {
  if (!Array.isArray(items) || !items.length) return '<div class="empty">No capabilities advertised by online workers.</div>';
  return items.map(item => `<div class="capability"><b>${esc(item.task_type)}</b><p>${Number(item.worker_count || 0)} online worker(s): ${esc((item.workers || []).join(', ') || '—')}</p></div>`).join('');
}
function renderOutcomeChart(counts) {
  const entries = Object.entries(counts || {});
  if (!entries.length) return '<div class="empty">No attempt records.</div>';
  const total = entries.reduce((sum, item) => sum + Number(item[1] || 0), 0) || 1;
  return entries.map(([status, count]) => `<div class="outcome-row"><span>${esc(status)}</span><div class="outcome-track"><div class="outcome-fill ${esc(status)}" style="width:${(Number(count)/total*100).toFixed(1)}%"></div></div><b>${count}</b></div>`).join('');
}
function renderS6Chart(loadTest) {
  if (!loadTest || !loadTest.points?.length) {
    $('s6Note').textContent = 'The retained M5 S6 validation report was not found. No benchmark values are fabricated.';
    return '<div class="empty">No retained S6 benchmark report found on this coordinator.</div>';
  }
  $('s6Note').textContent = `${loadTest.label} · Source: ${loadTest.source} · ${loadTest.scope}. Batch wall time includes process startup and CLI overhead; this is not worker-only execution time.`;
  const max = Math.max(1, ...loadTest.points.map(point => Number(point.workflows_per_minute)));
  return loadTest.points.map(point => `<div class="s6-row"><b>${point.concurrent_submissions}×</b><div class="s6-track"><div class="s6-fill" style="width:${(Number(point.workflows_per_minute)/max*100).toFixed(1)}%"></div></div><div style="text-align:right">${Number(point.workflows_per_minute).toFixed(2)} wf/min</div></div>`).join('');
}
function renderResourceMetrics(nodes) {
  const online = (nodes || []).filter(node => node.status === 'online');
  if (!online.length) return '<div class="empty">No online workers are currently reporting telemetry.</div>';
  return online.map(node => {
    const cpu = readNodeMetric(node, 'cpu_utilization_percent');
    const memory = readNodeMetric(node, 'memory_available_mb');
    const totalMemory = Number(node.capabilities?.hardware?.memory_total_mb);
    const battery = readNodeMetric(node, 'battery_percent');
    const memoryPct = memory != null && Number.isFinite(totalMemory) && totalMemory > 0 ? Math.max(0, Math.min(100, memory / totalMemory * 100)) : null;
    const line = (label, value, ratio, suffix) => `<div class="resource-line"><span>${label}</span><div class="resource-track">${ratio == null ? '' : `<div class="resource-fill" style="width:${Math.max(0,Math.min(100,ratio)).toFixed(1)}%"></div>`}</div><b>${value == null ? 'N/A' : esc(value + suffix)}</b></div>`;
    const age = node.metrics_age_seconds == null ? 'telemetry age unknown' : `sample ${Number(node.metrics_age_seconds).toFixed(1)}s ago`;
    return `<article class="resource-snapshot"><h4>${esc(node.node_id)}</h4>${line('CPU', cpu == null ? null : cpu.toFixed(1), cpu, '%')}${line('Free RAM', memory == null ? null : Math.round(memory), memoryPct, ' MB')}${line('Battery', battery == null ? null : battery.toFixed(0), battery, '%')}<div class="sub">${esc(age)}</div></article>`;
  }).join('');
}
function renderAnalytics(data) {
  const summary = data.summary || {};
  const kpis = [
    ['Workflows', summary.total_workflows ?? 0, 'Persisted records'],
    ['Completed', summary.completed_workflows ?? 0, 'Completed workflows'],
    ['Accepted attempts', summary.accepted_attempts ?? 0, `${summary.total_attempts ?? 0} total attempts`],
    ['Median workflow', summary.median_workflow_duration_ms == null ? 'N/A' : shortElapsed(summary.median_workflow_duration_ms), 'Completed records with timestamps']
  ];
  $('perfKpis').innerHTML = kpis.map(item => `<div class="perf-kpi"><span>${esc(item[0])}</span><b>${esc(item[1])}</b><small>${esc(item[2])}</small></div>`).join('');
  $('analytics').innerHTML = renderMetricChart(data.by_worker_task || []);
  $('workflowActivity').innerHTML = renderActivityChart(data.workflow_activity || []);
  $('attemptOutcomes').innerHTML = renderOutcomeChart(data.attempt_status_counts || {});
  $('capDistribution').innerHTML = renderCapabilityDistribution(data.capability_distribution || []);
  $('s6LoadTest').innerHTML = renderS6Chart(data.m5_s6_load_test);
  $('liveResourceMetrics').innerHTML = renderResourceMetrics(data.live_nodes || state?.nodes || []);
}
async function loadAnalytics() {
  try {
    const response = await fetch('/api/dashboard/analytics', {cache:'no-store'});
    const data = await response.json();
    if (!response.ok) throw new Error(data.error || 'Analytics failed');
    renderAnalytics(data);
  } catch (error) {
    $('analytics').innerHTML = `<div class="empty">${esc(error.message)}</div>`;
  }
}
async function previewTask() {
  const files = Array.from($('taskFile').files || []);
  const payload = {prompt:$('taskPrompt').value, operation:$('operation').value, file_name:files[0]?.name || '', file_names:files.map(file => file.name), content:$('taskContent').value};
  const response = await fetch('/api/dashboard/task/preview', {method:'POST', headers:{'Content-Type':'application/json'}, body:JSON.stringify(payload)});
  const data = await response.json();
  if (!response.ok) throw new Error(data.error || 'Task preview failed');
  const routing = Object.entries(data.eligible_by_capability || {}).map(([capability, nodes]) => capability + ': ' + (nodes.join(', ') || 'none')).join(' · ');
  $('taskDecision').innerHTML = `<b>${data.supported ? 'Ready to execute: ' : 'Cannot execute: '}${esc(data.label || data.operation || 'Unknown request')}</b><p>${esc(data.reason || '')}</p><p>Required capabilities: ${esc((data.required || []).join(', ') || '—')} · Workers: ${esc(routing || 'none')}</p><p class="sub">Request interpretation is deterministic; the configured local model runs only inside the selected LLM stage.</p>`;
  return data;
}
const sleep = ms => new Promise(resolve => setTimeout(resolve, ms));
async function waitForLaunch(launchId, launchInfo) {
  const deadline = Date.now() + 10 * 60 * 1000;
  let workflowId = null;
  while (Date.now() < deadline) {
    const response = await fetch('/api/dashboard/launches/' + encodeURIComponent(launchId), {cache:'no-store'});
    const launch = await response.json();
    if (!response.ok) throw new Error(launch.error || 'Could not track workflow launch');
    $('liveRunLog').textContent = launch.log_tail || $('liveRunLog').textContent;
    if (launch.status === 'failed' && !launch.workflow_id) throw new Error(launch.error || 'Workflow runner failed before registration');
    if (launch.workflow_id) {
      workflowId = launch.workflow_id;
      const detail = await fetchWorkflowDetail(workflowId);
      const terminal = renderLiveWorkflow(detail, launch);
      if (terminal) return {workflowId, workflow:detail.workflow, detail, launch};
    } else {
      $('submissionBody').textContent = `Launch ${launchId} · ${launch.status || 'starting'} · waiting for workflow registration`;
      $('runStateBadge').textContent = launch.status || 'starting';
    }
    await sleep(850);
  }
  throw new Error('Workflow is still running. Its live panel remains available; wait or select it from history.');
}
async function submitTask(event) {
  event.preventDefault();
  $('runTask').disabled = true;
  clearNotice();
  $('submissionResult').classList.add('show');
  $('submissionResult').scrollIntoView({behavior:'smooth', block:'start'});
  $('submissionTitle').textContent = 'Preparing MeshBrain workflow…';
  $('submissionBody').textContent = 'Checking the request against the current capability registry.';
  $('runStateBadge').textContent = 'preparing';
  $('liveRunStages').innerHTML = '<div class="empty">Waiting for workflow registration…</div>';
  $('liveRunFinal').classList.remove('show');
  $('liveRunFinal').innerHTML = '';
  $('liveRunLog').textContent = 'Waiting for engine output…';
  $('openHistory').disabled = true;
  try {
    const form = new FormData();
    form.append('prompt', $('taskPrompt').value);
    form.append('operation', $('operation').value);
    form.append('content', $('taskContent').value);
    form.append('language', $('codeLanguage').value || 'python');
    if ($('operation').value === 'local_chat') form.append('history', JSON.stringify(localChatHistory.slice(-8)));
    const files = Array.from($('taskFile').files || []);
    files.forEach(file => form.append('file', file, file.name));
    const response = await fetch('/api/dashboard/task/submit', {method:'POST', body:form});
    const data = await response.json();
    if (!response.ok) throw new Error(data.error || 'Submission failed');
    activeLaunch = data.launch_id;
    const routing = Object.entries(data.eligible_by_capability || {}).map(([capability, nodes]) => capability + ': ' + nodes.join(', ')).join(' · ');
    $('taskDecision').innerHTML = `<b>Interpreted as: ${esc(data.label || data.operation)}</b><p>${esc(data.reason || '')}</p><p>Required capabilities: ${esc((data.required || []).join(', ') || '—')}</p><p>Currently eligible: ${esc(routing || 'capability registry will decide at dispatch')}</p><p class="sub">Router: deterministic rules. LLM inference occurs in the workflow's LLM stage.</p>`;
    $('submissionTitle').textContent = `${data.label || data.operation} · submitted`;
    $('submissionBody').textContent = data.operation === 'batch_ocr'
      ? `Launch ${data.launch_id} · ${data.batch_document_count} documents · up to ${data.planned_parallelism} OCR stages in parallel across eligible workers.`
      : `Launch ${data.launch_id} · MeshBrain is creating the workflow and assigning its stages.`;
    showNotice('Task accepted. Live execution and outputs will appear below.');
    const finished = await waitForLaunch(data.launch_id, data);
    selectedWorkflow = finished.workflowId;
    if (data.operation === 'local_chat' && finished.workflow.status === 'completed') {
      const finalOutput = finished.detail.workflow_output || {};
      const responseText = finalOutput.response;
      if (typeof responseText === 'string' && responseText.trim()) {
        localChatHistory.push({role:'user', content:$('taskPrompt').value.trim()});
        localChatHistory.push({role:'assistant', content:responseText.trim()});
        localChatHistory = localChatHistory.slice(-8);
      }
    }
    const finalStatus = finished.workflow.status;
    $('submissionTitle').textContent = `${finished.workflow.workflow_name || data.label} · ${finalStatus}`;
    showNotice(`Workflow ${finished.workflowId} ${finalStatus}. Intermediate and final outputs are displayed in the Workbench.`);
    await refresh();
  } catch (error) {
    showNotice(error.message, true);
    $('submissionBody').textContent = error.message;
  } finally {
    $('runTask').disabled = false;
  }
}
async function downloadBundle() {
  const query = new URLSearchParams({node_id:$('newNodeId').value, coordinator_url:$('coordUrl').value || 'auto', advertise_host:$('advertiseHost').value, port:$('newWorkerPort').value});
  const response = await fetch('/api/dashboard/onboarding/bundle?' + query);
  if (!response.ok) { const data = await response.json().catch(() => ({})); throw new Error(data.error || 'Worker bundle could not be generated'); }
  const blob = await response.blob();
  const anchor = document.createElement('a'); anchor.href = URL.createObjectURL(blob); anchor.download = 'meshbrain_worker_' + $('newNodeId').value + '.zip'; anchor.click();
  setTimeout(() => URL.revokeObjectURL(anchor.href), 1000);
  showNotice('Worker bundle downloaded. Review README_ADD_WORKER.txt before installing it on the new device.');
}
async function downloadConfig() {
  const query = new URLSearchParams({node_id:$('newNodeId').value, coordinator_url:$('coordUrl').value || 'auto', advertise_host:$('advertiseHost').value, port:$('newWorkerPort').value});
  const response = await fetch('/api/dashboard/onboarding/config?' + query);
  const data = await response.json();
  if (!response.ok) throw new Error(data.error || 'Template could not be generated');
  const blob = new Blob([JSON.stringify(data.config, null, 4)], {type:'application/json'});
  const anchor = document.createElement('a'); anchor.href = URL.createObjectURL(blob); anchor.download = 'meshbrain_config.json'; anchor.click();
  URL.revokeObjectURL(anchor.href);
  showNotice('Configuration template downloaded. Normal same-LAN discovery uses auto; a URL is an advanced fallback.');
}
async function loadSavedLauncherConnections() {
  const select = $('savedLauncherConnection');
  try {
    const response = await fetch('/api/dashboard/onboarding/connections', {cache:'no-store'});
    const data = await response.json();
    if (!response.ok) throw new Error(data.error || 'Saved Launcher connections unavailable');
    const connections = data.connections || [];
    select.innerHTML = '<option value="">Enter a new device connection below</option>';
    connections.forEach((item, index) => {
      const option = document.createElement('option');
      option.value = String(index);
      option.textContent = `${item.name} · ${item.platform} · ${item.ssh_user}@${item.host}:${item.ssh_port}`;
      select.appendChild(option);
    });
    select._connections = connections;
  } catch (error) {
    select.innerHTML = '<option value="">Enter a new device connection below</option>';
    select._connections = [];
    console.warn('Could not load saved Launcher connections:', error.message);
  }
}
function useSavedLauncherConnection() {
  const select = $('savedLauncherConnection');
  if (!select.value) return;
  const index = Number.parseInt(select.value, 10);
  const connection = (select._connections || [])[index];
  if (!Number.isInteger(index) || !connection) return;
  $('onboardPlatform').value = connection.platform;
  setOnboardingDefaults();
  $('onboardHost').value = connection.host;
  $('onboardSshUser').value = connection.ssh_user;
  $('onboardSshPort').value = String(connection.ssh_port);
  $('onboardRemoteDir').value = connection.remote_dir;
  $('onboardProgress').textContent = `Loaded SSH connection details for ${connection.name}. Set a new unique MeshBrain node ID before deployment.`;
  $('onboardProgress').className = 'onboard-progress active';
}
function onboardingPayload() {
  return {
    platform:$('onboardPlatform').value,
    node_id:$('newNodeId').value.trim(),
    host:$('onboardHost').value.trim(),
    ssh_user:$('onboardSshUser').value.trim(),
    ssh_port:$('onboardSshPort').value,
    worker_port:$('newWorkerPort').value,
    remote_dir:$('onboardRemoteDir').value.trim()
  };
}
function setOnboardingDefaults() {
  const android = $('onboardPlatform').value === 'android';
  $('newNodeId').value = android ? 'android-ocr-03' : 'windows-llm-02';
  $('onboardSshPort').value = android ? '8022' : '22';
  $('newWorkerPort').value = android ? '5001' : '5002';
  $('onboardRemoteDir').value = android ? '~/meshbrain_worker' : 'C:/MeshBrainWorker';
}
function renderOnboardingJob(job) {
  const lines = (job.events || []).map(event => '• ' + event).join('\n');
  const details = job.error ? '\nERROR: ' + job.error : (job.message ? '\n' + job.message : '');
  $('onboardProgress').textContent = `${String(job.status || '').toUpperCase()} · ${job.progress || 0}%\n${job.step || ''}\n\n${lines}${details}`;
  $('onboardProgress').className = 'onboard-progress ' + (job.status === 'failed' ? 'bad' : (job.status === 'completed' ? 'ok' : 'active'));
  if (job.status === 'completed') showNotice(`Worker ${job.node_id} is registered and online.`);
  if (job.status === 'failed') showNotice(job.error || 'Worker deployment failed.', true);
  if (job.status === 'registered_unreachable') showNotice(job.message || 'Worker registered but its endpoint is unreachable.', true);
  if (job.status === 'awaiting_registration') showNotice(job.message || 'Worker started but has not registered yet.');
}
async function bootstrapSshWorker() {
  const response = await fetch('/api/dashboard/onboarding/ssh-bootstrap', {method:'POST', headers:{'Content-Type':'application/json'}, body:JSON.stringify(onboardingPayload())});
  const data = await response.json();
  if (!response.ok) throw new Error(data.error || 'SSH key setup could not be started');
  $('onboardProgress').textContent = data.message;
  $('onboardProgress').className = 'onboard-progress active';
  showNotice('SSH authorization terminal opened. Complete the one-time password prompt there.');
}
async function checkSshWorker() {
  const response = await fetch('/api/dashboard/onboarding/ssh-check', {method:'POST', headers:{'Content-Type':'application/json'}, body:JSON.stringify(onboardingPayload())});
  const data = await response.json();
  if (!response.ok) throw new Error(data.error || 'SSH check failed');
  $('onboardProgress').textContent = data.message;
  $('onboardProgress').className = 'onboard-progress ok';
  showNotice('SSH authentication verified. The device is ready for automated deployment.');
}
async function deployWorker() {
  const button = $('deployWorker');
  button.disabled = true;
  $('onboardProgress').textContent = 'Submitting deployment job…';
  $('onboardProgress').className = 'onboard-progress active';
  try {
    const response = await fetch('/api/dashboard/onboarding/deploy', {method:'POST', headers:{'Content-Type':'application/json'}, body:JSON.stringify(onboardingPayload())});
    const data = await response.json();
    if (!response.ok) throw new Error(data.error || 'Deployment could not be started');
    showNotice(`Deployment started for ${data.node_id}. Keep this page open to monitor progress.`);
    await pollOnboarding(data.job_id);
  } finally { button.disabled = false; }
}
async function pollOnboarding(jobId) {
  const deadline = Date.now() + 12 * 60 * 1000;
  while (Date.now() < deadline) {
    const response = await fetch('/api/dashboard/onboarding/jobs/' + encodeURIComponent(jobId), {cache:'no-store'});
    const data = await response.json();
    if (!response.ok) throw new Error(data.error || 'Deployment status unavailable');
    renderOnboardingJob(data);
    if (['completed','failed','awaiting_registration','registered_unreachable'].includes(data.status)) {
      if (['completed','awaiting_registration','registered_unreachable'].includes(data.status)) await refresh();
      return;
    }
    await new Promise(resolve => setTimeout(resolve, 1500));
  }
  throw new Error('Deployment status polling timed out. The server-side deployment may still be running; refresh Device Fleet and check the worker terminal.');
}
async function probeWorker() {
  const response = await fetch('/api/dashboard/nodes/probe', {method:'POST', headers:{'Content-Type':'application/json'}, body:JSON.stringify({base_url:$('probeUrl').value})});
  const data = await response.json();
  if (!response.ok) throw new Error(data.error || 'Probe failed');
  $('probeResult').textContent = `Reachable: ${data.base_url}\nNode: ${data.node_id}\nTasks: ${(data.tasks || []).join(', ') || 'none'}\nRegistered: ${data.registered ? 'yes' : 'not yet'}\n${data.message}`;
}

// Navigation, controls and history-detail entry points.
document.querySelectorAll('.nav button').forEach(button => button.addEventListener('click', () => showView(button.dataset.view)));
$('refresh').addEventListener('click', refresh);
$('previewTask').addEventListener('click', () => previewTask().catch(error => showNotice(error.message, true)));
$('taskForm').addEventListener('submit', submitTask);
$('downloadConfig').addEventListener('click', () => downloadConfig().catch(error => showNotice(error.message, true)));
$('downloadBundle').addEventListener('click', () => downloadBundle().catch(error => showNotice(error.message, true)));
$('probeWorker').addEventListener('click', () => probeWorker().catch(error => {$('probeResult').textContent = error.message;}));
$('onboardPlatform').addEventListener('change', setOnboardingDefaults);
$('savedLauncherConnection').addEventListener('change', useSavedLauncherConnection);
$('bootstrapSshWorker').addEventListener('click', () => bootstrapSshWorker().catch(error => { $('onboardProgress').textContent = error.message; $('onboardProgress').className = 'onboard-progress bad'; showNotice(error.message, true); }));
$('checkSshWorker').addEventListener('click', () => checkSshWorker().catch(error => { $('onboardProgress').textContent = error.message; $('onboardProgress').className = 'onboard-progress bad'; showNotice(error.message, true); }));
$('deployWorker').addEventListener('click', () => deployWorker().catch(error => { $('onboardProgress').textContent = error.message; $('onboardProgress').className = 'onboard-progress bad'; showNotice(error.message, true); }));
$('jobSearch').addEventListener('input', event => {filter = event.target.value.toLowerCase(); if (state) renderJobs(state.workflows || []);});
$('closeDetail').addEventListener('click', () => {$('workflowDetail').classList.remove('show'); selectedWorkflow = null;});
$('openHistory').addEventListener('click', async () => {
  const id = $('openHistory').dataset.workflowId;
  if (!id) return;
  showView('workflows');
  await selectWorkflow(id);
});
loadSavedLauncherConnections();
refresh();
setInterval(refresh, 5000);
</script></body></html>'''


def _is_loopback_request() -> bool:
    remote = request.remote_addr or ""
    try:
        address = ipaddress.ip_address(remote)
        if isinstance(address, ipaddress.IPv6Address) and address.ipv4_mapped:
            address = address.ipv4_mapped
        return address.is_loopback
    except ValueError:
        return False


def _local_ip() -> str:
    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    try:
        sock.connect(("8.8.8.8", 53))
        return sock.getsockname()[0]
    except OSError:
        return "127.0.0.1"
    finally:
        sock.close()


def _operation_catalog(nodes: list[dict], project_root: Path) -> dict:
    online = [n for n in nodes if n.get("status") == "online"]
    task_types = {task for node in online for task in (node.get("tasks") or [])}
    multimodal_file = (project_root / "workflows" / "multimodal_image_to_summary.json").is_file()
    llm_available = "llm" in task_types
    return {
        "summarize_text": {"label": "Text summarization", "required": ["summarize"], "supported": "summarize" in task_types},
        "ocr_image": {"label": "Image OCR", "required": ["ocr"], "supported": "ocr" in task_types},
        "batch_ocr": {"label": "Batch document OCR (distributed)", "required": ["ocr", "llm"], "supported": {"ocr", "llm"}.issubset(task_types)},
        "summarize_image": {"label": "Image to summary", "required": ["ocr", "summarize"], "supported": {"ocr", "summarize"}.issubset(task_types)},
        "classify_image": {"label": "Image classification", "required": ["vision"], "supported": "vision" in task_types},
        "multimodal_image": {"label": "Multimodal image analysis", "required": ["ocr", "vision", "summarize"], "supported": multimodal_file and {"ocr", "vision", "summarize"}.issubset(task_types)},
        "local_chat": {"label": "Local AI chat", "required": ["llm"], "supported": llm_available},
        "code_generation": {"label": "Code generation", "required": ["llm"], "supported": llm_available},
        "document_qa": {"label": "Document Q&A", "required": ["llm"], "supported": llm_available},
    }


def _build_live_capability_distribution(nodes: list[dict]) -> list[dict]:
    """Summarize capabilities from the exact live registry snapshot used by analytics."""
    workers_by_task: dict[str, list[str]] = {}
    for node in nodes or []:
        if str(node.get("status") or "").strip().lower() != "online":
            continue
        tasks = node.get("tasks") or []
        if isinstance(tasks, str):
            tasks = [tasks]
        for task in tasks:
            task_name = str(task).strip().lower()
            if task_name:
                workers_by_task.setdefault(task_name, []).append(str(node.get("node_id") or "unnamed-worker"))
    return [
        {"task_type": task, "worker_count": len(worker_ids), "workers": sorted(set(worker_ids))}
        for task, worker_ids in sorted(workers_by_task.items())
    ]


def _infer_operation(prompt: str, requested_operation: str, suffix: str, has_text: bool, catalog: dict) -> tuple[str | None, str]:
    allowed = set(catalog)
    prompt_text = (prompt or "").strip()
    text = prompt_text.lower()
    is_image = suffix in IMAGE_SUFFIXES

    def supported(operation: str) -> tuple[str | None, str]:
        if not catalog.get(operation, {}).get("supported"):
            return None, f"{catalog.get(operation, {}).get('label', operation)} cannot run because its required worker capability is unavailable."
        return operation, "Request mapped to a typed MeshBrain workflow; the selected LLM operation executes on a worker advertising the 'llm' capability."

    if requested_operation and requested_operation != "auto":
        if requested_operation not in allowed:
            return None, "Unknown operation selection."
        if requested_operation in {"ocr_image", "batch_ocr", "summarize_image", "classify_image", "multimodal_image"} and not is_image:
            return None, "This operation requires a supported image attachment."
        if requested_operation == "summarize_text" and not has_text:
            return None, "Text summarization requires pasted text or a TXT, MD or CSV attachment."
        if requested_operation in {"local_chat", "code_generation"} and not prompt_text:
            return None, "Enter a message or code-generation request in the task description."
        if requested_operation == "document_qa":
            if is_image and not catalog.get("ocr_image", {}).get("supported"):
                return None, "Image-based Document Q&A requires an online OCR worker."
            if not is_image and not has_text:
                return None, "Document Q&A requires an image, pasted text or a TXT/MD/CSV document."
            if not prompt_text:
                return None, "Enter a question to ask about the document."
        if requested_operation == "batch_ocr":
            if not catalog.get("batch_ocr", {}).get("supported"):
                return None, "Batch document OCR requires at least one online OCR worker and an online LLM worker for final consolidation."
            return "batch_ocr", "Multiple images will become independent OCR stages. MeshBrain will distribute ready stages across online OCR-capable workers and consolidate their extracted text."
        return supported(requested_operation)

    if is_image:
        document_question_cues = (
            "according to this document", "from this document", "ask this document",
            "question about this document", "what does this document", "what is written about",
            "what does this say", "who is mentioned", "when did", "where did",
            "invoice total", "receipt total", "total amount", "invoice date", "document date",
            "customer name", "company name", "line items", "account number", "reference number",
        )
        if any(term in text for term in document_question_cues):
            if not catalog.get("document_qa", {}).get("supported") or not catalog.get("ocr_image", {}).get("supported"):
                return None, "Image-based Document Q&A requires both OCR and an online generic LLM-capable worker."
            return "document_qa", "Detected a question about the attached document. MeshBrain will run OCR first, then send the extracted text and question to the LLM worker."
        if any(term in text for term in ("multimodal", "combine vision", "ocr and vision", "both ocr and vision", "analyze this image", "analyse this image", "describe this image", "inspect this image")):
            op = "multimodal_image"
        elif any(term in text for term in ("classify", "classification", "what is in this image", "what's in this image", "identify this image", "recognize this image")):
            op = "classify_image"
        elif any(term in text for term in ("summarize", "summary", "summarise")):
            op = "summarize_image"
        elif any(term in text for term in ("ocr", "extract text", "get the text", "read this image", "read the text", "read text", "transcribe")):
            op = "ocr_image"
        else:
            return None, "For an image, choose OCR, image summary, classification, multimodal analysis or Document Q&A."
        if not catalog.get(op, {}).get("supported"):
            return None, f"{catalog.get(op, {}).get('label', op)} cannot run because its required worker capability is unavailable."
        return op, "Request mapped to an existing image workflow."

    code_request_terms = (
        "generate code", "write code", "write a function", "write a python function",
        "python function", "javascript function", "typescript function", "java function",
        "c++ function", "cpp function", "c# function", "create a script", "code for",
        "program in", "debug this code", "explain this code", "python code", "javascript code",
        "typescript code", "java code", "sql query", "write a query",
    )
    if any(term in text for term in code_request_terms) or (
        any(verb in text for verb in ("write", "generate", "create", "implement", "debug"))
        and any(language in text for language in ("python", "javascript", "typescript", "java", "c++", "c#", "golang", "rust", "sql"))
        and any(noun in text for noun in ("function", "script", "program", "code", "query", "class"))
    ):
        return supported("code_generation")

    if has_text and any(term in text for term in (
        "according to this document", "from this document", "based on this document",
        "answer this question", "answer the question", "what does the document",
        "what does this say", "who is mentioned", "when did", "where did", "how many",
        "what is the date", "what is the amount", "invoice total", "receipt total",
        "customer name", "company name", "line items", "account number",
    )):
        if not prompt_text:
            return None, "Enter a question to ask about the supplied document."
        return supported("document_qa")

    if any(term in text for term in ("summarize", "summary", "summarise", "give me the key points", "key points")) and has_text:
        return supported("summarize_text")

    if prompt_text and not has_text:
        return supported("local_chat")

    return None, "Describe whether you want a summary, a question answered from a document, a local chat response or code generation. Unsupported operations are refused."


def _workflow_for_operation(
    project_root: Path,
    operation: str,
    launch_id: str,
    request_text: str,
    text_content: str = "",
    image_input: bool = False,
    language: str = "python",
    chat_history: list | None = None,
    image_input_names: list[str] | None = None,
    max_parallel_stages: int | None = None,
) -> dict:
    def base(name, description, inputs, tasks, output):
        return {"workflow_version": "1.0", "workflow_name": name, "description": description,
                "dashboard_launch_id": launch_id, "dashboard_request": request_text[:500],
                "inputs": inputs, "tasks": tasks, "output": output}

    image_schema = {"image": {"type": "file", "required": True}}
    text_schema = {"text": {"type": "text", "required": True}}
    if operation == "summarize_text":
        return base("dashboard_text_summary", "Dashboard-submitted text summarization.", text_schema,
                    [{"id": "summarize_text", "type": "summarize", "depends_on": [],
                      "input": {"text": {"$ref": "workflow.inputs.text"}}, "parameters": {"max_bullets": 5}}],
                    {"summary": {"$ref": "tasks.summarize_text.output.summary"}})
    if operation == "ocr_image":
        return base("dashboard_image_ocr", "Dashboard-submitted image OCR.", image_schema,
                    [{"id": "extract_text", "type": "ocr", "depends_on": [],
                      "input": {"image": {"$ref": "workflow.inputs.image"}},
                      "parameters": {"language": "eng", "page_segmentation_mode": 6}}],
                    {"text": {"$ref": "tasks.extract_text.output.text"}})
    if operation == "batch_ocr":
        input_names = list(image_input_names or [])
        if not 2 <= len(input_names) <= MAX_BATCH_IMAGES:
            raise ValueError(f"Batch OCR requires between 2 and {MAX_BATCH_IMAGES} image inputs.")
        if len(set(input_names)) != len(input_names):
            raise ValueError("Batch OCR input names must be unique.")
        tasks = []
        dependencies = []
        output = {}
        concat_parts = [
            "The following text was extracted independently from multiple documents. "
            "Keep each document distinct, compare common details where useful, and do not invent missing values.\n"
        ]
        for index, input_name in enumerate(input_names, start=1):
            task_id = f"ocr_doc_{index:02d}"
            output_name = f"document_{index:02d}_text"
            tasks.append({
                "id": task_id,
                "type": "ocr",
                "depends_on": [],
                "input": {"image": {"$ref": f"workflow.inputs.{input_name}"}},
                "parameters": {"language": "eng", "page_segmentation_mode": 6},
            })
            dependencies.append(task_id)
            output[output_name] = {"$ref": f"tasks.{task_id}.output.text"}
            concat_parts.extend([
                f"\n\nDOCUMENT {index} OCR TEXT:\n",
                {"$truncate": {
                    "value": {"$ref": f"tasks.{task_id}.output.text"},
                    "max_chars": 1800,
                    "suffix": "\n[document OCR excerpt truncated]",
                }},
            ])
        question = (request_text or "Create a concise consolidated summary of these documents. Preserve document-by-document distinctions and identify shared information.").strip()
        tasks.append({
            "id": "consolidate_documents",
            "type": "llm",
            "depends_on": dependencies,
            "input": {"text": {"$concat": concat_parts}},
            "parameters": {
                "operation": "document_qa",
                "question": question[:2000],
                "max_tokens": 512,
                "temperature": 0.1,
            },
        })
        output["consolidated_result"] = {"$ref": "tasks.consolidate_documents.output.text"}
        workflow = base(
            "dashboard_batch_document_ocr",
            "Variable-size document batch: independent OCR stages across the live worker pool, followed by grounded LLM consolidation.",
            {name: {"type": "file", "required": True} for name in input_names},
            tasks,
            output,
        )
        if max_parallel_stages is not None:
            workflow["execution"] = {"max_parallel_stages": max(1, min(int(max_parallel_stages), len(input_names)))}
        return workflow
    if operation == "classify_image":
        return base("dashboard_image_classification", "Dashboard-submitted MobileNetV2 image classification.", image_schema,
                    [{"id": "classify_image", "type": "vision", "depends_on": [],
                      "input": {"image": {"$ref": "workflow.inputs.image"}}, "parameters": {"top_k": 5}}],
                    {"predictions": {"$ref": "tasks.classify_image.output.predictions"}})
    if operation in {"summarize_image", "multimodal_image"}:
        workflow_file = "image_to_summary.json" if operation == "summarize_image" else "multimodal_image_to_summary.json"
        workflow = json.loads((project_root / "workflows" / workflow_file).read_text(encoding="utf-8-sig"))
        workflow["workflow_name"] = "dashboard_image_to_summary" if operation == "summarize_image" else "dashboard_multimodal_image_analysis"
        workflow["description"] = "Dashboard-submitted OCR followed by LLM summarization." if operation == "summarize_image" else "Dashboard-submitted parallel OCR and vision, followed by LLM synthesis."
        workflow["dashboard_launch_id"] = launch_id
        workflow["dashboard_request"] = request_text[:500]
        for task in workflow.get("tasks", []):
            if isinstance(task, dict) and task.get("type") == "summarize":
                parameters = dict(task.get("parameters") or {})
                parameters["max_tokens"] = 224
                task["parameters"] = parameters
        return workflow

    if operation in {"local_chat", "code_generation"}:
        task_parameters = {
            "operation": "chat" if operation == "local_chat" else "code",
            "max_tokens": 512,
            "temperature": 0.2,
        }
        if operation == "code_generation":
            task_parameters["language"] = language
        if operation == "local_chat" and chat_history:
            task_parameters["history"] = chat_history[-8:]
        return base(
            "dashboard_local_chat" if operation == "local_chat" else "dashboard_code_generation",
            "Dashboard-submitted local LLM chat." if operation == "local_chat" else "Dashboard-submitted code generation.",
            text_schema,
            [{"id": "llm_response", "type": "llm", "depends_on": [],
              "input": {"text": {"$ref": "workflow.inputs.text"}}, "parameters": task_parameters}],
            {"response": {"$ref": "tasks.llm_response.output.text"}},
        )

    if operation == "document_qa":
        llm_parameters = {"operation": "document_qa", "question": request_text, "max_tokens": 384, "temperature": 0.1}
        if image_input:
            return base(
                "dashboard_image_document_qa",
                "OCR on an eligible worker followed by grounded question answering on an eligible generic LLM worker.",
                image_schema,
                [
                    {"id": "extract_text", "type": "ocr", "depends_on": [],
                     "input": {"image": {"$ref": "workflow.inputs.image"}},
                     "parameters": {"language": "eng", "page_segmentation_mode": 6}},
                    {"id": "answer_question", "type": "llm", "depends_on": ["extract_text"],
                     "input": {"text": {"$ref": "tasks.extract_text.output.text"}},
                     "parameters": llm_parameters},
                ],
                {"answer": {"$ref": "tasks.answer_question.output.text"},
                 "source_text": {"$ref": "tasks.extract_text.output.text"}},
            )
        return base(
            "dashboard_text_document_qa",
            "Question answering grounded in the supplied text document.",
            text_schema,
            [{"id": "answer_question", "type": "llm", "depends_on": [],
              "input": {"text": {"$ref": "workflow.inputs.text"}}, "parameters": llm_parameters}],
            {"answer": {"$ref": "tasks.answer_question.output.text"}},
        )

    raise ValueError("Unsupported dashboard operation.")


def _resolve_workflow_outputs(definition: dict, stages: list[dict]) -> dict:
    """Resolve workflow.output references against persisted stage outputs."""
    by_id = {stage.get("stage_id"): stage for stage in stages}
    resolved = {}
    for output_name, reference in (definition.get("output") or {}).items():
        if not isinstance(reference, dict) or "$ref" not in reference:
            continue
        parts = str(reference["$ref"]).split(".")
        if len(parts) < 4 or parts[0] != "tasks" or parts[2] != "output":
            continue
        stage = by_id.get(parts[1])
        value = (stage or {}).get("output_data")
        for part in parts[3:]:
            value = value.get(part) if isinstance(value, dict) else None
        if value is not None:
            resolved[output_name] = value
    if not resolved:
        for stage in stages:
            if stage.get("status") == "completed" and stage.get("output_data") is not None:
                resolved[stage.get("stage_id") or "output"] = stage["output_data"]
    return resolved


def _build_workflow_visualization(definition: dict, stages: list[dict], workflow: dict) -> dict:
    """Build truthful DAG and attempt-timeline data from persisted workflow records."""
    task_definitions = (definition or {}).get("tasks") or []
    stage_by_id = {stage.get("stage_id"): stage for stage in stages}
    task_by_id = {task.get("id"): task for task in task_definitions if isinstance(task, dict) and task.get("id")}
    ordered_ids = [task.get("id") for task in task_definitions if isinstance(task, dict) and task.get("id")]
    ordered_ids.extend(stage_id for stage_id in stage_by_id if stage_id not in ordered_ids)

    nodes = []
    edges = []
    timeline_attempts = []
    for stage_id in ordered_ids:
        task = task_by_id.get(stage_id, {})
        stage = stage_by_id.get(stage_id, {})
        depends_on = task.get("depends_on") or stage.get("depends_on") or []
        attempts = stage.get("attempts") or []
        latest = attempts[-1] if attempts else {}
        accepted = next((attempt for attempt in reversed(attempts) if attempt.get("accepted")), None)
        nodes.append({
            "stage_id": stage_id,
            "task_type": task.get("type") or stage.get("task_type") or "unknown",
            "depends_on": list(depends_on) if isinstance(depends_on, (list, tuple)) else [],
            "status": stage.get("status", "pending"),
            "latest_worker": latest.get("node_id"),
            "accepted_worker": accepted.get("node_id") if accepted else None,
            "attempts": attempts,
            "output_sha256": stage.get("output_sha256"),
        })
        for dependency in depends_on if isinstance(depends_on, (list, tuple)) else []:
            if dependency in ordered_ids:
                edges.append({"source": dependency, "target": stage_id})

        for attempt in attempts:
            timeline_attempts.append({
                "attempt_id": attempt.get("attempt_id"),
                "stage_id": stage_id,
                "attempt_no": attempt.get("attempt_no"),
                "node_id": attempt.get("node_id"),
                "status": attempt.get("status"),
                "dispatched_at": attempt.get("dispatched_at"),
                "finished_at": attempt.get("finished_at"),
                "lease_expires_at": attempt.get("lease_expires_at"),
                "execution_ms": attempt.get("execution_ms"),
                "roundtrip_ms": attempt.get("roundtrip_ms"),
                "accepted": bool(attempt.get("accepted")),
                "error_code": attempt.get("error_code"),
                "metrics": attempt.get("metrics") or {},
            })

    start_at = workflow.get("started_at")
    end_at = workflow.get("finished_at") or datetime.now(timezone.utc).isoformat()
    return {
        "nodes": nodes,
        "edges": edges,
        "timeline": {"start_at": start_at, "end_at": end_at, "attempts": timeline_attempts},
    }


def _percentile(values: list[float], percentile: float) -> float | None:
    cleaned = sorted(float(value) for value in values if value is not None)
    if not cleaned:
        return None
    rank = max(1, min(len(cleaned), int(__import__("math").ceil(percentile * len(cleaned)))))
    return round(cleaned[rank - 1], 2)


def _parse_iso_datetime(value):
    if not value:
        return None
    try:
        parsed = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
        if parsed.tzinfo is None:
            parsed = parsed.replace(tzinfo=timezone.utc)
        return parsed.astimezone(timezone.utc)
    except (TypeError, ValueError):
        return None


def _load_m5_s6_baseline(project_root: Path) -> dict | None:
    """Read the retained M5 S6 report; never synthesize missing benchmark values."""
    report_path = project_root / "validation" / "M5_S6_Load_Test_Report.md"
    if not report_path.is_file():
        return None
    try:
        report = report_path.read_text(encoding="utf-8", errors="replace")
    except OSError:
        return None
    points = []
    pattern = re.compile(r"^\|\s*(1|2|4|8)\s*\|\s*(\d+)\s*/\s*\d+\s*\|\s*(\d+)\s*/\s*\d+\s*\|\s*([0-9.]+)\s*s\s*\|\s*([0-9.]+)\s*workflows/min\s*\|", re.I)
    for line in report.splitlines():
        match = pattern.match(line.strip())
        if match:
            concurrent, completed, attempts, wall_seconds, throughput = match.groups()
            points.append({
                "concurrent_submissions": int(concurrent),
                "completed_workflows": int(completed),
                "completed_stage_attempts": int(attempts),
                "batch_wall_seconds": float(wall_seconds),
                "workflows_per_minute": float(throughput),
            })
    if not points:
        return None
    return {
        "label": "M5 S6 concurrent admission validation",
        "source": "validation/M5_S6_Load_Test_Report.md",
        "scope": "single capacity-one worker under controlled concurrent submissions",
        "measurement_type": "measured",
        "points": points,
    }


def _build_dashboard_analytics(conn, project_root: Path) -> dict:
    """Build descriptive analytics from the persisted workflow and attempt schema."""
    workflow_rows = [dict(row) for row in conn.execute(
        "SELECT workflow_id,status,started_at,finished_at FROM workflows ORDER BY started_at"
    ).fetchall()]
    attempt_rows = [dict(row) for row in conn.execute(
        """SELECT a.node_id,s.task_type,a.status,a.accepted,a.execution_ms,a.roundtrip_ms,
                  a.dispatched_at,a.finished_at
           FROM attempts a JOIN stages s ON s.logical_task_id=a.logical_task_id
           ORDER BY a.dispatched_at"""
    ).fetchall()]

    workflow_status_counts = {}
    activity = {}
    workflow_durations = []
    for row in workflow_rows:
        status = str(row.get("status") or "unknown")
        workflow_status_counts[status] = workflow_status_counts.get(status, 0) + 1
        started = _parse_iso_datetime(row.get("started_at"))
        if started:
            day = started.date().isoformat()
            bucket = activity.setdefault(day, {"day": day, "total": 0, "completed": 0, "other": 0})
            bucket["total"] += 1
            if status == "completed":
                bucket["completed"] += 1
            else:
                bucket["other"] += 1
        finished = _parse_iso_datetime(row.get("finished_at"))
        if status == "completed" and started and finished and finished >= started:
            workflow_durations.append((finished - started).total_seconds() * 1000.0)

    grouped = {}
    attempt_status_counts = {}
    for row in attempt_rows:
        status = str(row.get("status") or "unknown")
        attempt_status_counts[status] = attempt_status_counts.get(status, 0) + 1
        key = (str(row.get("node_id") or "unknown"), str(row.get("task_type") or "unknown"))
        bucket = grouped.setdefault(key, {"node_id": key[0], "task_type": key[1], "attempts": 0,
            "accepted": 0, "deferred": 0, "failed": 0, "superseded": 0, "expired": 0,
            "execution_samples": [], "roundtrip_samples": []})
        bucket["attempts"] += 1
        if status == "deferred": bucket["deferred"] += 1
        if status == "failed": bucket["failed"] += 1
        if status == "superseded": bucket["superseded"] += 1
        if status == "expired": bucket["expired"] += 1
        if bool(row.get("accepted")):
            bucket["accepted"] += 1
            if row.get("execution_ms") is not None:
                bucket["execution_samples"].append(float(row["execution_ms"]))
            if row.get("roundtrip_ms") is not None:
                bucket["roundtrip_samples"].append(float(row["roundtrip_ms"]))

    by_worker_task = []
    for bucket in grouped.values():
        executions = bucket.pop("execution_samples")
        roundtrips = bucket.pop("roundtrip_samples")
        bucket["latency_sample_count"] = len(executions)
        bucket["avg_execution_ms"] = round(sum(executions) / len(executions), 2) if executions else None
        bucket["median_execution_ms"] = _percentile(executions, 0.50)
        bucket["p95_execution_ms"] = _percentile(executions, 0.95)
        bucket["avg_roundtrip_ms"] = round(sum(roundtrips) / len(roundtrips), 2) if roundtrips else None
        bucket["p95_roundtrip_ms"] = _percentile(roundtrips, 0.95)
        by_worker_task.append(bucket)
    by_worker_task.sort(key=lambda item: (item["task_type"], item["node_id"]))

    ordered_activity = sorted(activity.values(), key=lambda item: item["day"])[-14:]
    total_attempts = len(attempt_rows)
    accepted_attempts = sum(1 for row in attempt_rows if bool(row.get("accepted")))
    total_workflows = len(workflow_rows)
    return {
        "generated_at": datetime.now(timezone.utc).isoformat(),
        "summary": {
            "total_workflows": total_workflows,
            "completed_workflows": workflow_status_counts.get("completed", 0),
            "partial_workflows": workflow_status_counts.get("partial", 0),
            "failed_workflows": workflow_status_counts.get("failed", 0),
            "running_workflows": workflow_status_counts.get("running", 0),
            "total_attempts": total_attempts,
            "accepted_attempts": accepted_attempts,
            "median_workflow_duration_ms": _percentile(workflow_durations, 0.50),
        },
        "workflow_status_counts": workflow_status_counts,
        "attempt_status_counts": attempt_status_counts,
        "workflow_activity": ordered_activity,
        "by_worker_task": by_worker_task,
        "m5_s6_load_test": _load_m5_s6_baseline(project_root),
        "data_semantics": {
            "execution_latency": "Accepted attempts with non-null execution_ms only.",
            "roundtrip_latency": "Accepted attempts with non-null roundtrip_ms only.",
            "workflow_activity": "Grouped by persisted workflow started_at date.",
            "resources": "Live resource values are supplied by the current membership registry, not reconstructed from historical attempts.",
        },
    }

_SUMMARY_TRAILING_FRAGMENTS = {
    "a", "an", "the", "and", "or", "but", "to", "of", "for", "with", "from",
    "as", "at", "by", "on", "in", "that", "which", "who", "whose", "into",
    "onto", "over", "under", "before", "after", "because", "while", "when", "where",
}


def _workflow_output_quality_warnings(definition: dict, workflow_output: dict) -> list[str]:
    """Return conservative warnings; never infer a precise model finish reason from text alone."""
    warnings: list[str] = []
    summary = workflow_output.get("summary") if isinstance(workflow_output, dict) else None
    if not isinstance(summary, str) or not summary.strip():
        return warnings

    summarize_task = next((
        task for task in (definition.get("tasks") or [])
        if isinstance(task, dict) and task.get("type") == "summarize"
    ), None)
    parameters = summarize_task.get("parameters", {}) if summarize_task else {}
    requested_bullets = parameters.get("max_bullets") if isinstance(parameters, dict) else None
    bullet_lines = [line for line in summary.splitlines() if re.match(r"^\s*(?:[-*•]|\d+[.)])\s+", line)]
    if isinstance(requested_bullets, int) and len(bullet_lines) > requested_bullets:
        warnings.append(
            f"The workflow requested at most {requested_bullets} bullet points, but the model returned {len(bullet_lines)}."
        )

    cleaned = summary.rstrip()
    last_word_match = re.search(r"([A-Za-z]+)[\s\W]*$", cleaned)
    if last_word_match and last_word_match.group(1).lower() in _SUMMARY_TRAILING_FRAGMENTS:
        warnings.append(
            "The summary appears to end mid-phrase. This is a text-based warning; the worker finish reason was not retained for this historical attempt."
        )
    return warnings


def _attempt_metrics_quality_warnings(stages: list[dict]) -> list[str]:
    """Surface explicit worker-reported truncation; do not infer it from text."""
    warnings = []
    for stage in stages or []:
        for attempt in stage.get("attempts", []):
            metrics = attempt.get("metrics") or {}
            finish_reason = str(metrics.get("finish_reason") or "").lower()
            if metrics.get("output_truncated") is True or finish_reason in {"length", "max_tokens", "token_limit"}:
                warnings.append(
                    f"Stage '{stage.get('stage_id', 'unknown')}' attempt {attempt.get('attempt_no', '?')} "
                    f"on {attempt.get('node_id', 'unknown worker')} reported output truncation "
                    f"({finish_reason or 'worker flag'})."
                )
    return warnings


def _ensure_onboarding_node_id_available(node_id: str, nodes: list[dict]) -> None:
    """Reject IDs already used by an online or suspect worker.

    Offline records do not reserve an identity forever; a recovered or
    re-provisioned device may reuse its former ID after it is no longer active.
    """
    for node in nodes or []:
        existing_id = str(node.get("node_id", "")).strip()
        status = str(node.get("status", "")).strip().lower()
        if existing_id == node_id and status in {"online", "suspect"}:
            raise ValueError(
                f"Node ID '{node_id}' is already present in the active worker registry. "
                "Choose a different unique node ID before generating this bundle."
            )


def _normalize_coordinator_url(value: str | None) -> str:
    """Use mDNS discovery by default; accept an explicit base URL only as fallback."""
    coordinator_url = str(value or "auto").strip().rstrip("/") or "auto"
    if coordinator_url.lower() == "auto":
        return "auto"
    parsed = urlsplit(coordinator_url)
    if parsed.scheme not in {"http", "https"} or not parsed.hostname or parsed.path not in {"", "/"} or parsed.query or parsed.fragment or parsed.username:
        raise ValueError("Use 'auto' for same-LAN mDNS discovery, or enter a coordinator base URL for an advanced VPN/subnet setup.")
    return coordinator_url


def _pid_is_alive(pid: int) -> bool:
    """Check a process without sending a signal (os.kill(pid, 0) is unsafe on Windows)."""
    try:
        pid = int(pid)
    except (TypeError, ValueError):
        return False
    if pid <= 0:
        return False
    if os.name == "nt":
        import ctypes
        from ctypes import wintypes
        kernel32 = ctypes.WinDLL("kernel32", use_last_error=True)
        kernel32.OpenProcess.argtypes = [wintypes.DWORD, wintypes.BOOL, wintypes.DWORD]
        kernel32.OpenProcess.restype = wintypes.HANDLE
        kernel32.GetExitCodeProcess.argtypes = [wintypes.HANDLE, ctypes.POINTER(wintypes.DWORD)]
        kernel32.GetExitCodeProcess.restype = wintypes.BOOL
        kernel32.CloseHandle.argtypes = [wintypes.HANDLE]
        kernel32.CloseHandle.restype = wintypes.BOOL
        handle = kernel32.OpenProcess(0x1000, False, pid)  # PROCESS_QUERY_LIMITED_INFORMATION
        if not handle:
            return ctypes.get_last_error() == 5  # Access denied means a process exists but is not queryable.
        try:
            exit_code = wintypes.DWORD()
            return bool(kernel32.GetExitCodeProcess(handle, ctypes.byref(exit_code)) and exit_code.value == 259)  # STILL_ACTIVE
        finally:
            kernel32.CloseHandle(handle)
    try:
        os.kill(pid, 0)
        return True
    except ProcessLookupError:
        return False
    except PermissionError:
        return True
    except OSError:
        return False


def _preview_output(value, limit: int = 220) -> str:
    """Return a readable compact preview, including partial stage outputs."""
    stage_labels = {
        "extract_text": "OCR",
        "classify_image": "Vision",
        "summarize_text": "Summary",
        "synthesize": "Synthesis",
    }

    def flatten(item, depth=0):
        if depth > 5 or item is None:
            return ""
        if isinstance(item, str):
            return " ".join(item.split())
        if isinstance(item, (int, float, bool)):
            return str(item)
        if isinstance(item, list):
            parts = [flatten(child, depth + 1) for child in item]
            return " · ".join(part for part in parts if part)
        if isinstance(item, dict):
            preferred = ("summary", "answer", "text", "label", "description", "result", "predictions")
            selected_key = next((key for key in preferred if key in item and item[key] not in (None, "")), None)
            if selected_key is not None:
                return flatten(item[selected_key], depth + 1)
            parts = []
            for key, child in item.items():
                child_text = flatten(child, depth + 1)
                if not child_text:
                    continue
                label = stage_labels.get(str(key), str(key).replace("_", " ").title())
                parts.append(f"{label}: {child_text}")
            return " · ".join(parts) if parts else ""
        return str(item)

    text = flatten(value).strip()
    return text if len(text) <= limit else text[: limit - 1].rstrip() + "…"


def register_dashboard(app, nodes_snapshot, coordinator_file):
    """Register local-only Control Center routes on the existing coordinator Flask app."""
    project_root = Path(coordinator_file).resolve().parent
    database_path = project_root / "data" / "state" / "meshbrain.db"
    config_path = project_root / "meshbrain_config.json"
    engine_path = project_root / "meshbrain_workflow_engine.py"
    runner_path = project_root / "meshbrain_dashboard_task_runner.py"
    upload_dir = project_root / "data" / "dashboard_uploads"
    workflow_dir = project_root / "data" / "dashboard_workflows"
    log_dir = project_root / "runs" / "dashboard_submissions"
    launch_dir = log_dir / "launches"

    from meshbrain_onboarding import OnboardingManager, OnboardingError
    onboarding_manager = OnboardingManager(project_root, lambda: read_nodes())

    def require_local():
        if not _is_loopback_request():
            return jsonify({"error": "Dashboard is local-only. Open it on the coordinator PC."}), 403
        return None

    def db_connection():
        if not database_path.is_file():
            raise FileNotFoundError(f"Workflow database not found: {database_path}")
        conn = sqlite3.connect(database_path.resolve().as_uri() + "?mode=ro", uri=True, timeout=8)
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA busy_timeout=8000")
        return conn

    def read_nodes():
        data = nodes_snapshot() or {}
        return data.get("nodes", []) if isinstance(data, dict) else []

    def parse_json(value, fallback=None):
        if not value:
            return fallback
        try:
            return json.loads(value)
        except (TypeError, ValueError):
            return fallback

    def workflow_stages(conn, workflow_id):
        rows = conn.execute("SELECT * FROM stages WHERE workflow_id=? ORDER BY rowid", (workflow_id,)).fetchall()
        result = []
        for row in rows:
            stage = dict(row)
            attempt_columns = {column[1] for column in conn.execute("PRAGMA table_info(attempts)").fetchall()}
            metrics_column = ",worker_metrics_json" if "worker_metrics_json" in attempt_columns else ""
            attempts = conn.execute(
                """SELECT attempt_id,attempt_no,node_id,node_incarnation,status,dispatched_at,finished_at,
                          lease_expires_at,error_code,result_sha256,accepted,execution_ms,roundtrip_ms,consistency,decision_json"""
                + metrics_column + " FROM attempts WHERE logical_task_id=? ORDER BY attempt_no",
                (stage["logical_task_id"],),
            ).fetchall()
            stage["attempts"] = []
            for a in attempts:
                item = dict(a)
                item["decision"] = parse_json(item.pop("decision_json", None), {})
                item["metrics"] = parse_json(item.pop("worker_metrics_json", None), {})
                stage["attempts"].append(item)
            output = parse_json(stage.get("output_json"), None)
            stage["output_data"] = output
            stage.pop("output_json", None)
            result.append(stage)
        return result

    def find_workflow_for_launch(launch_id):
        if not database_path.exists():
            return None
        with closing(db_connection()) as conn:
            rows = conn.execute("SELECT workflow_id,definition_json,status,started_at,finished_at,error FROM workflows ORDER BY started_at DESC LIMIT 150").fetchall()
        for row in rows:
            definition = parse_json(row["definition_json"], {})
            if isinstance(definition, dict) and definition.get("dashboard_launch_id") == launch_id:
                return dict(row)
        return None

    def update_launch_manifest(launch_id):
        path = launch_dir / f"{launch_id}.json"
        if not path.is_file():
            return None
        try:
            manifest = json.loads(path.read_text(encoding="utf-8"))
        except (OSError, ValueError):
            return None
        found = find_workflow_for_launch(launch_id)
        if found:
            manifest["workflow_id"] = found["workflow_id"]
            manifest["workflow_status"] = found["status"]
            manifest["workflow_started_at"] = found["started_at"]
            manifest["workflow_finished_at"] = found.get("finished_at")
            manifest["workflow_error"] = found.get("error")
            manifest["status"] = found["status"] if found["status"] in {"completed", "partial", "failed", "cancelled"} else "running"
            path.write_text(json.dumps(manifest, indent=2), encoding="utf-8")
            return manifest

        # If the runner exited before it could persist a workflow record, surface
        # the failure instead of leaving the launch permanently marked running.
        pid = manifest.get("pid")
        created = manifest.get("created_at")
        age = 0.0
        try:
            age = max(0.0, (datetime.now(timezone.utc) - datetime.fromisoformat(str(created).replace("Z", "+00:00"))).total_seconds())
        except (TypeError, ValueError):
            pass
        if pid and age > 8 and not _pid_is_alive(pid):
            log_path = Path(manifest.get("log_path", "")).resolve()
            tail = ""
            if log_path.is_relative_to(log_dir.resolve()) and log_path.is_file():
                tail = log_path.read_text(encoding="utf-8", errors="replace")[-3000:]
            manifest["status"] = "failed"
            manifest["error"] = "Workflow runner exited before a workflow record was created. See log_tail."
            manifest["log_tail"] = tail
            path.write_text(json.dumps(manifest, indent=2), encoding="utf-8")
        return manifest

    @app.get("/dashboard")
    def dashboard_page():
        denied = require_local()
        if denied:
            return denied
        return Response(DASHBOARD_HTML, mimetype="text/html; charset=utf-8", headers={"Cache-Control": "no-store"})

    @app.get("/api/dashboard/snapshot")
    def dashboard_snapshot():
        denied = require_local()
        if denied:
            return denied
        try:
            nodes = read_nodes()
            with closing(db_connection()) as conn:
                rows = conn.execute("SELECT workflow_id,definition_json,status,started_at,finished_at,error FROM workflows ORDER BY started_at DESC LIMIT 100").fetchall()
                workflows = []
                for row in rows:
                    item = dict(row)
                    definition = parse_json(item.pop("definition_json"), {})
                    item["workflow_name"] = definition.get("workflow_name", "workflow") if isinstance(definition, dict) else "workflow"
                    stage_rows = conn.execute("SELECT stage_id,logical_task_id,task_type,status,output_json FROM stages WHERE workflow_id=? ORDER BY rowid", (item["workflow_id"],)).fetchall()
                    attempt_columns = {column[1] for column in conn.execute("PRAGMA table_info(attempts)").fetchall()}
                    metrics_column = ",worker_metrics_json" if "worker_metrics_json" in attempt_columns else ""
                    stage_data = []
                    for stage_row in stage_rows:
                        stage_item = dict(stage_row)
                        stage_item["output_data"] = parse_json(stage_item.pop("output_json"), None)
                        attempt_rows = conn.execute(
                            "SELECT attempt_no,node_id,status,accepted,finishED_at" + metrics_column + " FROM attempts WHERE logical_task_id=? ORDER BY attempt_no",
                            (stage_item["logical_task_id"],),
                        ).fetchall()
                        stage_item["attempts"] = []
                        for attempt_row in attempt_rows:
                            attempt_item = dict(attempt_row)
                            attempt_item["metrics"] = parse_json(attempt_item.pop("worker_metrics_json", None), {})
                            stage_item["attempts"].append(attempt_item)
                        stage_item.pop("logical_task_id", None)
                        stage_data.append(stage_item)
                    item["stage_count"] = len(stage_data)
                    item["completed_stages"] = sum(1 for stage in stage_data if stage["status"] == "completed")
                    item["operation"] = definition.get("workflow_name", "workflow") if isinstance(definition, dict) else "workflow"
                    item["dashboard_request"] = definition.get("dashboard_request", "") if isinstance(definition, dict) else ""
                    definition = definition if isinstance(definition, dict) else {}
                    final_values = _resolve_workflow_outputs(definition, stage_data)
                    item["result_preview"] = _preview_output(final_values) if final_values else ""
                    item["quality_warnings"] = _workflow_output_quality_warnings(definition, final_values)
                    item["quality_warnings"].extend(_attempt_metrics_quality_warnings(stage_data))
                    workflows.append(item)
            host = _local_ip()
            return jsonify({"generated_at": datetime.now(timezone.utc).isoformat(), "nodes": nodes,
                            "workflows": workflows, "node_count": len(nodes),
                            "operations": _operation_catalog(nodes, project_root),
                            "coordinator_url": f"http://{host}:8000"})
        except Exception as error:
            app.logger.exception("Dashboard snapshot failed")
            return jsonify({"error": f"Could not read dashboard state: {type(error).__name__}: {error}"}), 500

    @app.get("/api/dashboard/workflows/<workflow_id>")
    def dashboard_workflow_detail(workflow_id):
        denied = require_local()
        if denied:
            return denied
        try:
            with closing(db_connection()) as conn:
                row = conn.execute("SELECT * FROM workflows WHERE workflow_id=?", (workflow_id,)).fetchone()
                if row is None:
                    return jsonify({"error": "Workflow not found"}), 404
                workflow = dict(row)
                workflow["definition"] = parse_json(workflow.pop("definition_json"), {})
                raw_inputs = parse_json(workflow.pop("inputs_ref"), {})
                workflow["inputs"] = {k: (v[:500] + "…" if isinstance(v, str) and len(v) > 500 else v) for k, v in raw_inputs.items()}
                stages = workflow_stages(conn, workflow_id)
            definition = workflow.get("definition") or {}
            workflow_output = _resolve_workflow_outputs(definition, stages)
            quality_warnings = _workflow_output_quality_warnings(definition, workflow_output)
            quality_warnings.extend(_attempt_metrics_quality_warnings(stages))
            visualization = _build_workflow_visualization(definition, stages, workflow)
            return jsonify({"workflow": workflow, "stages": stages, "workflow_output": workflow_output,
                            "quality_warnings": quality_warnings,
                            "visualization": visualization,
                            "result_preview": _preview_output(workflow_output) if workflow_output else ""})
        except Exception as error:
            app.logger.exception("Dashboard workflow detail failed")
            return jsonify({"error": f"Could not read workflow detail: {type(error).__name__}: {error}"}), 500

    @app.get("/api/dashboard/workflows/<workflow_id>/log")
    def dashboard_workflow_log(workflow_id):
        denied = require_local()
        if denied:
            return denied
        try:
            log_file = None
            if launch_dir.exists():
                for path in launch_dir.glob("*.json"):
                    try:
                        item = json.loads(path.read_text(encoding="utf-8"))
                    except (OSError, ValueError):
                        continue
                    if item.get("workflow_id") == workflow_id:
                        candidate = Path(item.get("log_path", "" )).resolve()
                        if candidate.is_relative_to(log_dir.resolve()) and candidate.is_file():
                            log_file = candidate
                            break
            if not log_file:
                return jsonify({"log": "No dashboard launch log linked to this workflow."})
            with log_file.open("r", encoding="utf-8", errors="replace") as handle:
                handle.seek(max(0, log_file.stat().st_size - 16000))
                text = handle.read()
            return jsonify({"log": text})
        except Exception as error:
            return jsonify({"error": str(error)}), 500

    @app.post("/api/dashboard/task/preview")
    def dashboard_task_preview():
        denied = require_local()
        if denied:
            return denied
        data = request.get_json(silent=True) or {}
        filenames = data.get("file_names") if isinstance(data.get("file_names"), list) else []
        filenames = [str(name) for name in filenames if str(name).strip()]
        filename = str(data.get("file_name") or (filenames[0] if filenames else ""))
        suffix = Path(filename).suffix.lower()
        content = str(data.get("content") or "")
        has_text = bool(content.strip()) or suffix in TEXT_SUFFIXES
        requested_operation = str(data.get("operation") or "auto")
        if requested_operation == "auto" and len(filenames) > 1:
            requested_operation = "batch_ocr"
        nodes = read_nodes()
        catalog = _operation_catalog(nodes, project_root)
        op, reason = _infer_operation(str(data.get("prompt") or ""), requested_operation, suffix, has_text, catalog)
        if op == "batch_ocr":
            image_suffixes = [Path(name).suffix.lower() for name in filenames]
            if not 2 <= len(filenames) <= MAX_BATCH_IMAGES:
                op, reason = None, f"Batch OCR requires 2–{MAX_BATCH_IMAGES} image files."
            elif any(item not in IMAGE_SUFFIXES for item in image_suffixes):
                op, reason = None, "Every Batch OCR attachment must be a JPG, PNG, BMP or TIFF image."
            else:
                ocr_workers = [node for node in nodes if node.get("status") == "online" and "ocr" in (node.get("tasks") or [])]
                reason = f"MeshBrain will create {len(filenames)} independent OCR stages. {len(ocr_workers)} online OCR workers are currently eligible; ready stages will be distributed in parallel up to that worker count."
        if not filenames and not content.strip() and data.get("operation") == "auto":
            op, reason = None, "Attach a file or paste content before running a task."
        required = catalog.get(op, {}).get("required", []) if op else []
        if op == "document_qa" and suffix in IMAGE_SUFFIXES:
            required = ["ocr", "llm"]
        online_nodes = [n for n in read_nodes() if n.get("status") == "online"]
        eligible_by_capability = {
            capability: [n.get("node_id") for n in online_nodes if capability in (n.get("tasks") or [])]
            for capability in required
        }
        eligible_nodes = sorted({node_id for values in eligible_by_capability.values() for node_id in values})
        return jsonify({"supported": op is not None, "operation": op, "label": catalog.get(op, {}).get("label") if op else None,
                        "reason": reason, "required": required, "eligible_nodes": eligible_nodes,
                        "eligible_by_capability": eligible_by_capability})

    @app.post("/api/dashboard/task/submit")
    def dashboard_task_submit():
        denied = require_local()
        if denied:
            return denied
        prompt = str(request.form.get("prompt") or "").strip()
        requested_operation = str(request.form.get("operation") or "auto")
        pasted_text = str(request.form.get("content") or "")
        uploads = [item for item in request.files.getlist("file") if item and item.filename]
        filename = uploads[0].filename if uploads else ""
        suffix = Path(filename).suffix.lower()
        has_text = bool(pasted_text.strip()) or suffix in TEXT_SUFFIXES
        if requested_operation == "auto" and len(uploads) > 1:
            requested_operation = "batch_ocr"
        nodes = read_nodes()
        catalog = _operation_catalog(nodes, project_root)
        for item in uploads:
            item_suffix = Path(item.filename).suffix.lower()
            if item_suffix not in IMAGE_SUFFIXES | TEXT_SUFFIXES:
                return jsonify({"error": f"Unsupported attachment type '{item_suffix}'. Use JPG/PNG/BMP/TIFF or TXT/MD/CSV."}), 415
        operation, reason = _infer_operation(prompt, requested_operation, suffix, has_text, catalog)
        if operation is None:
            return jsonify({"error": reason, "supported_operations": [k for k, v in catalog.items() if v["supported"]]}), 422
        if len(uploads) > 1 and operation != "batch_ocr":
            return jsonify({"error": "Multiple attachments are supported only by Batch document OCR. Select that operation to distribute images across workers."}), 400
        image_operations = {"ocr_image", "summarize_image", "classify_image", "multimodal_image"}
        image_document_qa = operation == "document_qa" and suffix in IMAGE_SUFFIXES
        batch_image_payloads = []
        if operation == "batch_ocr":
            if not 2 <= len(uploads) <= MAX_BATCH_IMAGES:
                return jsonify({"error": f"Batch document OCR requires between 2 and {MAX_BATCH_IMAGES} images."}), 400
            if any(Path(item.filename).suffix.lower() not in IMAGE_SUFFIXES for item in uploads):
                return jsonify({"error": "Every Batch OCR attachment must be a JPG, PNG, BMP or TIFF image."}), 415
            total_bytes = 0
            for item in uploads:
                payload = item.stream.read(MAX_IMAGE_BYTES + 1)
                if not payload:
                    return jsonify({"error": f"Image '{Path(item.filename).name}' is empty."}), 400
                if len(payload) > MAX_IMAGE_BYTES:
                    return jsonify({"error": f"Image '{Path(item.filename).name}' exceeds the 8 MB per-image limit."}), 413
                total_bytes += len(payload)
                if total_bytes > MAX_BATCH_IMAGE_BYTES:
                    return jsonify({"error": f"The complete batch exceeds the {MAX_BATCH_IMAGES * 8} MB upload limit."}), 413
                batch_image_payloads.append((Path(item.filename).suffix.lower(), payload))
            task_text = prompt or "Extract text from each document and provide a consolidated, document-by-document summary."
            if len(task_text) > 2000:
                return jsonify({"error": "Batch OCR instructions must not exceed 2,000 characters."}), 413
            eligible_ocr_workers = [node for node in nodes if node.get("status") == "online" and "ocr" in (node.get("tasks") or [])]
            eligible_llm_workers = [node for node in nodes if node.get("status") == "online" and "llm" in (node.get("tasks") or [])]
            if not eligible_ocr_workers:
                return jsonify({"error": "No online OCR workers are available."}), 422
            if not eligible_llm_workers:
                return jsonify({"error": "Batch document OCR needs an online LLM worker for final consolidation."}), 422
        elif operation in image_operations or image_document_qa:
            if not uploads or not filename or suffix not in IMAGE_SUFFIXES:
                return jsonify({"error": "This operation requires an attached JPG, PNG, BMP or TIFF file."}), 400
            payload = uploads[0].stream.read(MAX_IMAGE_BYTES + 1)
            if not payload:
                return jsonify({"error": "The selected image file is empty."}), 400
            if len(payload) > MAX_IMAGE_BYTES:
                return jsonify({"error": "Image exceeds the 8 MB upload limit."}), 413
            task_text = ""
        else:
            upload = uploads[0] if uploads else None
            if upload and filename:
                if suffix not in TEXT_SUFFIXES:
                    return jsonify({"error": "Text attachments must be TXT, MD or CSV."}), 415
                payload = upload.stream.read(64 * 1024 + 1)
                if len(payload) > 64 * 1024:
                    return jsonify({"error": "Text attachment exceeds 64 KB."}), 413
                try:
                    file_text = payload.decode("utf-8-sig")
                except UnicodeDecodeError:
                    return jsonify({"error": "Text attachment must be UTF-8 encoded."}), 415
                if pasted_text.strip():
                    pasted_text = pasted_text.strip() + "\n\n" + file_text
                else:
                    pasted_text = file_text
            pasted_text = pasted_text.strip()
            if operation in {"local_chat", "code_generation"}:
                if not prompt:
                    return jsonify({"error": "Enter a message or code-generation request."}), 400
                task_text = prompt
                if pasted_text:
                    task_text += "\n\nSUPPLIED CONTEXT / SOURCE:\n" + pasted_text
            else:
                task_text = pasted_text
            if operation in {"summarize_text", "document_qa"} and not task_text:
                return jsonify({"error": "This operation requires pasted text or a TXT/MD/CSV document."}), 400
            if operation == "summarize_text" and len(task_text) > MAX_TEXT_CHARS:
                return jsonify({"error": f"Text summarization is limited to {MAX_TEXT_CHARS} characters to remain compatible with the deployed Android summary workers."}), 413
            if operation in {"local_chat", "code_generation", "document_qa"} and len(task_text) > MAX_LLM_INPUT_CHARS:
                return jsonify({"error": f"Text exceeds the configured generic LLM input limit of {MAX_LLM_INPUT_CHARS} characters."}), 413

        language = str(request.form.get("language") or "python").strip().lower()
        if language not in {"python", "javascript", "typescript", "java", "c", "cpp", "csharp", "go", "rust", "sql", "bash", "html", "css"}:
            return jsonify({"error": "Unsupported code language selection."}), 400
        chat_history = []
        if operation == "local_chat":
            try:
                chat_history = json.loads(request.form.get("history") or "[]")
            except ValueError:
                return jsonify({"error": "Chat history must be valid JSON."}), 400
            if not isinstance(chat_history, list) or len(chat_history) > 8:
                return jsonify({"error": "Chat history must contain at most eight messages."}), 400

        if not engine_path.is_file() or not runner_path.is_file():
            return jsonify({"error": "Workflow engine or dashboard task runner is missing. Copy both dashboard modules into the project root."}), 500
        launch_id = uuid.uuid4().hex[:12]
        upload_dir.mkdir(parents=True, exist_ok=True)
        workflow_dir.mkdir(parents=True, exist_ok=True)
        launch_dir.mkdir(parents=True, exist_ok=True)
        log_path = (log_dir / f"{launch_id}.log").resolve()
        batch_input_names = [f"image_{index:02d}" for index in range(1, len(batch_image_payloads) + 1)] if operation == "batch_ocr" else []
        batch_parallelism = min(len(batch_input_names), len(eligible_ocr_workers)) if batch_input_names else None
        workflow = _workflow_for_operation(
            project_root, operation, launch_id, prompt,
            text_content=task_text if not (operation in image_operations or image_document_qa or operation == "batch_ocr") else "",
            image_input=(operation in image_operations or image_document_qa),
            language=language,
            chat_history=chat_history,
            image_input_names=batch_input_names,
            max_parallel_stages=batch_parallelism,
        )
        workflow_path = workflow_dir / f"{launch_id}.json"
        workflow_path.write_text(json.dumps(workflow, indent=2), encoding="utf-8")
        command = [sys.executable, "-u", str(runner_path), "--workflow", str(workflow_path.resolve())]
        input_path = None
        input_paths = []
        if operation == "batch_ocr":
            supplied_inputs = {}
            for index, ((image_suffix, image_payload), input_name) in enumerate(zip(batch_image_payloads, batch_input_names), start=1):
                saved_path = upload_dir / f"{launch_id}_{index:02d}{image_suffix}"
                saved_path.write_bytes(image_payload)
                supplied_inputs[input_name] = str(saved_path.resolve())
                input_paths.append(str(saved_path.resolve()))
            input_path = upload_dir / f"{launch_id}_inputs.json"
            input_path.write_text(json.dumps(supplied_inputs, indent=2), encoding="utf-8")
            command.extend(["--inputs-json", str(input_path.resolve())])
        elif operation in image_operations or image_document_qa:
            input_path = upload_dir / f"{launch_id}{suffix}"
            input_path.write_bytes(payload)
            input_paths = [str(input_path.resolve())]
            command.extend(["--image", str(input_path.resolve())])
        else:
            input_path = upload_dir / f"{launch_id}.txt"
            input_path.write_text(task_text, encoding="utf-8")
            input_paths = [str(input_path.resolve())]
            command.extend(["--text-file", str(input_path.resolve())])
        manifest = {"launch_id": launch_id, "status": "launching", "operation": operation,
                    "created_at": datetime.now(timezone.utc).isoformat(), "workflow_path": str(workflow_path.resolve()),
                    "input_path": str(input_path.resolve()), "input_paths": input_paths, "log_path": str(log_path)}
        manifest_path = launch_dir / f"{launch_id}.json"
        manifest_path.write_text(json.dumps(manifest, indent=2), encoding="utf-8")
        try:
            with log_path.open("w", encoding="utf-8") as log:
                flags = getattr(subprocess, "CREATE_NO_WINDOW", 0) if os.name == "nt" else 0
                process = subprocess.Popen(command, cwd=str(project_root), stdin=subprocess.DEVNULL,
                                           stdout=log, stderr=subprocess.STDOUT, close_fds=True,
                                           creationflags=flags, start_new_session=(os.name != "nt"))
            manifest["pid"] = process.pid
            manifest["status"] = "running"
            manifest_path.write_text(json.dumps(manifest, indent=2), encoding="utf-8")
        except Exception as error:
            manifest["status"] = "failed"
            manifest["error"] = f"{type(error).__name__}: {error}"
            manifest_path.write_text(json.dumps(manifest, indent=2), encoding="utf-8")
            app.logger.exception("Dashboard task launch failed")
            return jsonify({"error": manifest["error"]}), 500
        required = catalog[operation].get("required", [])
        if operation == "document_qa" and image_document_qa:
            required = ["ocr", "llm"]
        eligible_by_capability = {
            capability: [n.get("node_id") for n in nodes if n.get("status") == "online" and capability in (n.get("tasks") or [])]
            for capability in required
        }
        return jsonify({"status": "launched", "launch_id": launch_id, "operation": operation,
                        "label": catalog[operation]["label"], "reason": reason,
                        "required": required, "eligible_by_capability": eligible_by_capability,
                        "batch_document_count": len(batch_image_payloads),
                        "planned_parallelism": batch_parallelism,
                        "router": "deterministic-rule-router"}), 202

    @app.get("/api/dashboard/launches/<launch_id>")
    def dashboard_launch_status(launch_id):
        denied = require_local()
        if denied:
            return denied
        if not launch_id.isalnum() or len(launch_id) > 32:
            return jsonify({"error": "Invalid launch ID"}), 400
        manifest = update_launch_manifest(launch_id)
        if manifest is None:
            return jsonify({"error": "Launch not found"}), 404
        log = ""
        p = Path(manifest.get("log_path", "" )).resolve()
        if p.is_relative_to(log_dir.resolve()) and p.is_file():
            with p.open("r", encoding="utf-8", errors="replace") as handle:
                handle.seek(max(0, p.stat().st_size - 5000))
                log = handle.read()
        manifest["log_tail"] = log
        return jsonify(manifest)

    @app.get("/api/dashboard/analytics")
    def dashboard_analytics():
        denied = require_local()
        if denied:
            return denied
        try:
            with closing(db_connection()) as conn:
                payload = _build_dashboard_analytics(conn, project_root)
            payload["live_nodes"] = read_nodes()
            payload["capability_distribution"] = _build_live_capability_distribution(payload["live_nodes"])
            return jsonify(payload)
        except Exception as error:
            return jsonify({"error": str(error)}), 500

    def parse_onboarding_args():
        node_id = request.args.get("node_id", "").strip()
        coordinator_url = _normalize_coordinator_url(request.args.get("coordinator_url", "auto"))
        advertise_host = request.args.get("advertise_host", "auto").strip() or "auto"
        try:
            port = int(request.args.get("port", "5002"))
        except ValueError:
            raise ValueError("Worker port must be an integer.")
        if not node_id or len(node_id) > 64 or any(c not in "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789-_" for c in node_id):
            raise ValueError("Node ID must contain only letters, numbers, hyphens and underscores.")
        if not 1 <= port <= 65535:
            raise ValueError("Worker port must be between 1 and 65535.")
        _ensure_onboarding_node_id_available(node_id, read_nodes())
        if advertise_host != "auto" and (not advertise_host or any(c.isspace() for c in advertise_host) or any(c in advertise_host for c in "/\\?#")):
            raise ValueError("Advertised host must be an IP address or host name without a scheme or path.")
        return node_id, coordinator_url, advertise_host, port

    def make_worker_config(node_id, coordinator_url, advertise_host, port):
        if not config_path.is_file():
            raise FileNotFoundError("Coordinator meshbrain_config.json was not found.")
        source = json.loads(config_path.read_text(encoding="utf-8-sig"))
        return {
            "cluster": {"coordinator_url": coordinator_url, "api_token": "PASTE_SHARED_COORDINATOR_TOKEN_HERE"},
            "worker": {"enabled": True, "node_id": node_id, "port": port, "advertise_host": advertise_host},
            "llm": source.get("llm", {"base_url": "http://127.0.0.1:11434", "model": "qwen2.5:1.5b-instruct"}),
            "ocr": source.get("ocr", {"engine": "tesseract", "executable": "tesseract", "language": "eng", "page_segmentation_mode": 6, "max_image_size_mb": 8, "timeout_seconds": 60}),
        }

    @app.get("/api/dashboard/onboarding/config")
    def dashboard_onboarding_config():
        denied = require_local()
        if denied:
            return denied
        try:
            node_id, coordinator_url, advertise_host, port = parse_onboarding_args()
            config = make_worker_config(node_id, coordinator_url, advertise_host, port)
            return jsonify({"config": config, "warning": "API token intentionally omitted. Insert it locally on the new device."})
        except (ValueError, OSError, json.JSONDecodeError) as error:
            return jsonify({"error": str(error)}), 400

    @app.get("/api/dashboard/onboarding/bundle")
    def dashboard_onboarding_bundle():
        denied = require_local()
        if denied:
            return denied
        try:
            node_id, coordinator_url, advertise_host, port = parse_onboarding_args()
            config = make_worker_config(node_id, coordinator_url, advertise_host, port)
            required_files = [
                "windows_worker.py", "meshbrain_config.py", "meshbrain_discovery.py",
                "meshbrain_membership.py", "meshbrain_capabilities.py", "meshbrain_executor_registry.py",
                "meshbrain_llm.py",
            ]
            worker_source = (project_root / "windows_worker.py").read_text(encoding="utf-8", errors="replace")
            if "from meshbrain_vision import" in worker_source or "import meshbrain_vision" in worker_source:
                required_files.append("meshbrain_vision.py")
            missing = [name for name in required_files if not (project_root / name).is_file()]
            if missing:
                return jsonify({"error": "Cannot build worker bundle; missing source files: " + ", ".join(missing)}), 500

            vision_model = project_root / "data" / "models" / "vision" / "mobilenetv2-12.onnx"
            vision_labels = project_root / "data" / "models" / "vision" / "synset.txt"
            vision_artifacts_included = vision_model.is_file() and vision_labels.is_file()
            vision_note = (
                "The MobileNetV2 model and ImageNet labels are included in this bundle."
                if vision_artifacts_included else
                "The model files are not present on the coordinator, so vision will remain unavailable until mobilenetv2-12.onnx and synset.txt are copied into data/models/vision."
            )
            readme = rf"""MESHBRAIN WINDOWS WORKER — ONBOARDING

Node ID: {node_id}
Coordinator: {coordinator_url}
Worker endpoint: http://<advertised-host>:{port}
Advertised host: {advertise_host}

1. Extract this ZIP into a folder such as C:\MeshBrainWorker.
2. Install Python 3.10 or newer.
3. Install Tesseract OCR and ensure tesseract.exe is on PATH. IMPORTANT: the current windows_worker.py imports Tesseract at startup and will refuse to start if it is missing, even for a summarization-only node.
4. Run install_worker_dependencies.bat.
5. Edit meshbrain_config.json and replace PASTE_SHARED_COORDINATOR_TOKEN_HERE with the existing cluster API token. Do not send the token over chat or commit this file.
6. On the same LAN, keep coordinator_url=auto and advertise_host=auto; the worker tries mDNS discovery first. For a remote node or blocked mDNS, connect it and the coordinator PC to the same private VPN/overlay network, then set coordinator_url to the coordinator's VPN URL and advertise_host to this PC's VPN-reachable IP.
7. Allow inbound TCP {port} in Windows Firewall from the coordinator PC's LAN/VPN address only. The new worker must reach coordinator TCP 8000, and the coordinator must reach the advertised worker address and port {port}. Do not expose the current shared-token HTTP service to the public Internet.
8. Optional LLM capability: install Ollama, pull the configured model ({config['llm'].get('model', 'configured model')}) and keep Ollama listening on {config['llm'].get('base_url', 'http://127.0.0.1:11434')}. This enables the legacy summarize executor plus the generic chat/code/document-Q&A executor.
9. Optional vision: install requirements-vision.txt. {vision_note} The classifier reports ImageNet labels; it is not object detection.
10. Run start_worker.bat. The worker registers itself with the coordinator. Refresh Device Fleet to see its advertised capabilities.

Troubleshooting: check that the worker's /health and /capabilities endpoints respond locally, then use Device Fleet → Test a worker endpoint from the coordinator. Confirm the node ID is unique.
"""
            installer = r"""@echo off
setlocal
cd /d "%~dp0"
set "PYTHON_CMD="

rem Prefer the Python Launcher, but support python.exe installations without py.exe.
py -3 --version >nul 2>nul
if not errorlevel 1 set "PYTHON_CMD=py -3"
if not defined PYTHON_CMD (
  python --version >nul 2>nul
  if not errorlevel 1 set "PYTHON_CMD=python"
)
if not defined PYTHON_CMD (
  echo Python 3.10+ was not found. Install Python and ensure either 'py -3' or 'python' works.
  pause
  exit /b 1
)
%PYTHON_CMD% -c "import sys; raise SystemExit(0 if sys.version_info >= (3,10) else 1)"
if errorlevel 1 (
  echo Python 3.10 or newer is required.
  pause
  exit /b 1
)
%PYTHON_CMD% -m venv .venv
if errorlevel 1 exit /b 1
.venv\Scripts\python.exe -m pip install --upgrade pip
if errorlevel 1 exit /b 1
.venv\Scripts\python.exe -m pip install -r requirements-worker.txt
if errorlevel 1 exit /b 1
echo Dependencies installed. Install Tesseract and configure meshbrain_config.json before starting the worker.
pause
"""
            starter = r"""@echo off
setlocal
cd /d "%~dp0"
if not exist .venv\Scripts\python.exe (
  echo Run install_worker_dependencies.bat first.
  pause
  exit /b 1
)
.venv\Scripts\python.exe windows_worker.py
pause
"""
            requirements = "Flask>=3.0,<4\nrequests>=2.31\npsutil>=5.9\nzeroconf>=0.132\n"
            buffer = __import__("io").BytesIO()
            import zipfile
            with zipfile.ZipFile(buffer, "w", compression=zipfile.ZIP_DEFLATED, compresslevel=6) as archive:
                for name in required_files:
                    archive.write(project_root / name, arcname=name)
                for name in ("meshbrain_vision.py",):
                    if name not in required_files and (project_root / name).is_file():
                        archive.write(project_root / name, arcname=name)
                archive.writestr("meshbrain_config.json", json.dumps(config, indent=4))
                archive.writestr("requirements-worker.txt", requirements)
                archive.writestr("requirements-vision.txt", "numpy>=2.1,<3\nPillow>=11,<13\nonnxruntime==1.32.0\n")
                if vision_artifacts_included:
                    archive.write(vision_model, arcname="data/models/vision/mobilenetv2-12.onnx")
                    archive.write(vision_labels, arcname="data/models/vision/synset.txt")
                archive.writestr("install_worker_dependencies.bat", installer)
                archive.writestr("start_worker.bat", starter)
                archive.writestr("README_ADD_WORKER.txt", readme)
            payload = buffer.getvalue()
            filename = f"meshbrain_worker_{node_id}.zip"
            return Response(payload, mimetype="application/zip", headers={"Content-Disposition": f'attachment; filename="{filename}"', "Content-Length": str(len(payload)), "Cache-Control": "no-store"})
        except (ValueError, OSError, json.JSONDecodeError) as error:
            return jsonify({"error": str(error)}), 400

    @app.get("/api/dashboard/onboarding/connections")
    def dashboard_onboarding_connections():
        denied = require_local()
        if denied:
            return denied
        try:
            return jsonify({"connections": onboarding_manager.saved_connections()})
        except (OSError, ValueError, KeyError) as error:
            return jsonify({"error": str(error)}), 500

    @app.post("/api/dashboard/onboarding/ssh-bootstrap")
    def dashboard_onboarding_ssh_bootstrap():
        denied = require_local()
        if denied:
            return denied
        try:
            payload = request.get_json(silent=True) or {}
            return jsonify(onboarding_manager.launch_ssh_bootstrap(payload)), 202
        except (ValueError, OnboardingError, OSError) as error:
            return jsonify({"error": str(error)}), 400

    @app.post("/api/dashboard/onboarding/ssh-check")
    def dashboard_onboarding_ssh_check():
        denied = require_local()
        if denied:
            return denied
        try:
            payload = request.get_json(silent=True) or {}
            return jsonify(onboarding_manager.check_ssh(payload))
        except (ValueError, OnboardingError, OSError) as error:
            return jsonify({"error": str(error)}), 400

    @app.post("/api/dashboard/onboarding/deploy")
    def dashboard_onboarding_deploy():
        denied = require_local()
        if denied:
            return denied
        try:
            payload = request.get_json(silent=True) or {}
            job_id = onboarding_manager.start(payload)
            job = onboarding_manager.get(job_id) or {}
            return jsonify({"job_id": job_id, "node_id": job.get("node_id"), "status": job.get("status")}), 202
        except (ValueError, OSError) as error:
            return jsonify({"error": str(error)}), 400

    @app.get("/api/dashboard/onboarding/jobs/<job_id>")
    def dashboard_onboarding_job(job_id):
        denied = require_local()
        if denied:
            return denied
        if not job_id.isalnum() or len(job_id) != 12:
            return jsonify({"error": "Invalid onboarding job ID."}), 400
        job = onboarding_manager.get(job_id)
        if job is None:
            return jsonify({"error": "Onboarding job not found. Jobs are held in coordinator memory."}), 404
        return jsonify(job)

    @app.post("/api/dashboard/nodes/probe")
    def dashboard_node_probe():
        denied = require_local()
        if denied:
            return denied
        data = request.get_json(silent=True) or {}
        base_url = str(data.get("base_url") or "").strip().rstrip("/")
        parsed = urlsplit(base_url)
        if parsed.scheme not in {"http", "https"} or not parsed.hostname or parsed.hostname in {"localhost", "127.0.0.1", "0.0.0.0"}:
            return jsonify({"error": "Enter a reachable worker address, not localhost."}), 400
        try:
            health = requests.get(base_url + "/health", timeout=(2, 4))
            health.raise_for_status()
            health_data = health.json()
            capability = requests.get(base_url + "/capabilities", timeout=(2, 5))
            capability.raise_for_status()
            cap_data = capability.json()
            node_id = health_data.get("node_id")
            if not node_id or cap_data.get("node_id") != node_id:
                raise ValueError("Health and capability endpoints reported inconsistent node identity.")
            registered = any(n.get("node_id") == node_id and n.get("status") == "online" for n in read_nodes())
            return jsonify({"base_url": base_url, "node_id": node_id, "tasks": cap_data.get("tasks", []),
                            "registered": registered,
                            "message": "Worker is already registered." if registered else "Worker endpoint is reachable. Start its MeshBrain membership client; it will register itself automatically."})
        except (requests.RequestException, ValueError) as error:
            return jsonify({"error": f"Worker could not be reached or returned invalid capabilities: {error}"}), 502

    return {"database_path": database_path, "project_root": project_root}
