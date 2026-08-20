#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
A股主板选股筛选器 - WebSocket秒级实时推送服务器
使用异步并发请求，实现秒级行情刷新
依赖：pip install tornado requests
运行：python server.py
访问：http://localhost:8888
"""

import tornado.web
import tornado.websocket
import tornado.ioloop
import tornado.gen
import tornado.httpclient
import json
import re
import os
from datetime import datetime, time
from collections import defaultdict

# ==================== 配置 ====================
BASE_DIR = os.path.dirname(os.path.abspath(__file__))
CONFIG_FILE = os.path.join(BASE_DIR, 'config.json')
SW_FILE = os.path.join(BASE_DIR, 'sw_industry.json')
CODES_FILE = os.path.join(BASE_DIR, 'stock_codes.json')

def load_config():
    """加载外部配置文件"""
    defaults = {
        'port': 8888, 'push_interval': 1, 'push_interval_break': 5,
        'push_interval_closed': 30, 'batch_size': 150, 'concurrent_limit': 20,
        'request_timeout': 4,
        'market_indices': [
            {'code': 'sh000001', 'name': '上证指数'},
            {'code': 'sz399001', 'name': '深证成指'},
            {'code': 'sz399006', 'name': '创业板指'},
            {'code': 'sh000688', 'name': '科创50'},
            {'code': 'sh000985', 'name': '全A股'},
            {'code': 'bj899050', 'name': '北证50'},
        ]
    }
    try:
        with open(CONFIG_FILE, 'r', encoding='utf-8') as f:
            cfg = json.load(f)
        defaults.update(cfg)
    except (FileNotFoundError, json.JSONDecodeError) as e:
        print(f"配置文件加载失败，使用默认配置: {e}")
    return defaults

CONFIG = load_config()
PORT = CONFIG['port']
PUSH_INTERVAL = CONFIG['push_interval']
PUSH_INTERVAL_BREAK = CONFIG['push_interval_break']
PUSH_INTERVAL_CLOSED = CONFIG['push_interval_closed']
BATCH_SIZE = CONFIG['batch_size']
CONCURRENT_LIMIT = CONFIG['concurrent_limit']
REQUEST_TIMEOUT = CONFIG['request_timeout']
MARKET_INDICES = CONFIG['market_indices']

# ==================== 全局状态 ====================
clients = set()
stock_data = None
last_update = None
prev_stock_map = {}
async_client = tornado.httpclient.AsyncHTTPClient(max_clients=CONCURRENT_LIMIT)

# ==================== 交易时段判断 ====================
def get_market_phase():
    """返回当前市场阶段: 'trading' | 'break' | 'closed'"""
    now = datetime.now()
    # 周末
    if now.weekday() >= 5:
        return 'closed'
    t = now.time()
    # 9:15-11:30 交易（含集合竞价）
    if time(9, 15) <= t < time(11, 30):
        return 'trading'
    # 11:30-13:00 午休
    if time(11, 30) <= t < time(13, 0):
        return 'break'
    # 13:00-15:00 交易
    if time(13, 0) <= t < time(15, 0):
        return 'trading'
    return 'closed'

def get_push_interval():
    phase = get_market_phase()
    if phase == 'trading':
        return PUSH_INTERVAL
    elif phase == 'break':
        return PUSH_INTERVAL_BREAK
    return PUSH_INTERVAL_CLOSED

# ==================== 股票数据加载 ====================
def load_stock_data():
    """加载股票代码和申万行业映射"""
    with open(SW_FILE, 'r', encoding='utf-8') as f:
        sw = json.load(f)
    with open(CODES_FILE, 'r', encoding='utf-8') as f:
        codes_data = json.load(f)
    codes = codes_data.get('codes', [])
    data = {
        'codes': codes,
        'industry': sw.get('industry1', {}),
        'industry2': sw.get('industry2', {}),
        'industry3': sw.get('industry3', {})
    }
    print(f"加载完成: {len(codes)}只股票, "
          f"{sw.get('level1_count', 0)}个一级, "
          f"{sw.get('level2_count', 0)}个二级, "
          f"{sw.get('level3_count', 0)}个三级行业")
    return data


# ==================== 异步行情拉取 ====================
@tornado.gen.coroutine
def fetch_batch_async(codes, include_orderbook=True, max_retries=2):
    """异步拉取一批股票行情（带重试）"""
    url = f"https://qt.gtimg.cn/q={','.join(codes)}"
    text = None
    for attempt in range(max_retries + 1):
        try:
            resp = yield async_client.fetch(url, request_timeout=REQUEST_TIMEOUT, validate_cert=False)
            text = resp.body.decode('gbk', errors='ignore')
            break
        except tornado.httpclient.HTTPClientError as e:
            if attempt < max_retries:
                yield tornado.gen.sleep(0.3)
            else:
                return []
        except Exception as e:
            if attempt < max_retries:
                yield tornado.gen.sleep(0.3)
            else:
                return []

    results = []
    ind_map = STOCK_DATA['industry']
    ind2_map = STOCK_DATA['industry2']
    ind3_map = STOCK_DATA.get('industry3', {})

    for code in codes:
        m = re.search(rf'v_{code}="([^"]*)"', text)
        if not m:
            continue
        p = m.group(1).split('~')
        pure_code = code[2:]
        try:
            item = {
                'code': pure_code,
                'name': p[1] if len(p) > 1 else '',
                'latest': float(p[3]) if len(p) > 3 and p[3] else None,
                'change': float(p[31]) if len(p) > 31 and p[31] else None,
                'changePercent': float(p[32]) if len(p) > 32 and p[32] else None,
                'high': float(p[33]) if len(p) > 33 and p[33] else None,
                'low': float(p[34]) if len(p) > 34 and p[34] else None,
                'amplitude': float(p[43]) if len(p) > 43 and p[43] else None,
                'volumeRatio': float(p[49]) if len(p) > 49 and p[49] else None,
                'volume': int(p[6]) if len(p) > 6 and p[6] else None,
                'turnoverRate': float(p[38]) if len(p) > 38 and p[38] else None,
                'amount': float(p[37]) * 10000 if len(p) > 37 and p[37] else None,
                'outerVolume': int(p[7]) if len(p) > 7 and p[7] else None,
                'innerVolume': int(p[8]) if len(p) > 8 and p[8] else None,
                'totalMarketCap': float(p[45]) * 1e8 if len(p) > 45 and p[45] else None,
                'peTTM': float(p[53]) if len(p) > 53 and p[53] else None,
                'pb': float(p[46]) if len(p) > 46 and p[46] else None,
                'circulatingMarketCap': float(p[44]) * 1e8 if len(p) > 44 and p[44] else None,
                'industry': ind_map.get(pure_code, '未知'),
                'industry2': ind2_map.get(pure_code, '未知'),
                'industry3': ind3_map.get(pure_code, '未知'),
            }
            if include_orderbook:
                item['orderBook'] = {
                    'bids': [
                        {'price': float(p[9]) if len(p) > 9 and p[9] else None, 'volume': int(p[10]) if len(p) > 10 and p[10] else None},
                        {'price': float(p[11]) if len(p) > 11 and p[11] else None, 'volume': int(p[12]) if len(p) > 12 and p[12] else None},
                        {'price': float(p[13]) if len(p) > 13 and p[13] else None, 'volume': int(p[14]) if len(p) > 14 and p[14] else None},
                        {'price': float(p[15]) if len(p) > 15 and p[15] else None, 'volume': int(p[16]) if len(p) > 16 and p[16] else None},
                        {'price': float(p[17]) if len(p) > 17 and p[17] else None, 'volume': int(p[18]) if len(p) > 18 and p[18] else None},
                    ],
                    'asks': [
                        {'price': float(p[19]) if len(p) > 19 and p[19] else None, 'volume': int(p[20]) if len(p) > 20 and p[20] else None},
                        {'price': float(p[21]) if len(p) > 21 and p[21] else None, 'volume': int(p[22]) if len(p) > 22 and p[22] else None},
                        {'price': float(p[23]) if len(p) > 23 and p[23] else None, 'volume': int(p[24]) if len(p) > 24 and p[24] else None},
                        {'price': float(p[25]) if len(p) > 25 and p[25] else None, 'volume': int(p[26]) if len(p) > 26 and p[26] else None},
                        {'price': float(p[27]) if len(p) > 27 and p[27] else None, 'volume': int(p[28]) if len(p) > 28 and p[28] else None},
                    ]
                }
            results.append(item)
        except (ValueError, IndexError) as e:
            continue
    return results


@tornado.gen.coroutine
def fetch_all_stocks_async(include_orderbook=False):
    """异步并发拉取全部股票行情"""
    codes = STOCK_DATA['codes']
    batches = [codes[i:i + BATCH_SIZE] for i in range(0, len(codes), BATCH_SIZE)]
    futures = [fetch_batch_async(batch, include_orderbook=include_orderbook) for batch in batches]
    results = yield futures

    all_stocks = []
    for batch_result in results:
        all_stocks.extend(batch_result)

    ind_sums = defaultdict(lambda: [0.0, 0])
    ind2_sums = defaultdict(lambda: [0.0, 0])
    ind3_sums = defaultdict(lambda: [0.0, 0])
    for s in all_stocks:
        pct = s['changePercent']
        if pct is not None:
            ind_sums[s['industry']][0] += pct
            ind_sums[s['industry']][1] += 1
            ind2_sums[s['industry2']][0] += pct
            ind2_sums[s['industry2']][1] += 1
            ind3_sums[s.get('industry3', '其他')][0] += pct
            ind3_sums[s.get('industry3', '其他')][1] += 1

    stats1 = {k: v[0] / v[1] for k, v in ind_sums.items() if v[1] > 0}
    stats2 = {k: v[0] / v[1] for k, v in ind2_sums.items() if v[1] > 0}
    stats3 = {k: v[0] / v[1] for k, v in ind3_sums.items() if v[1] > 0}

    return {
        'stocks': all_stocks,
        'count': len(all_stocks),
        'time': datetime.now().strftime('%Y-%m-%d %H:%M:%S'),
        'industryStats': {'level1': stats1, 'level2': stats2, 'level3': stats3}
    }


@tornado.gen.coroutine
def fetch_market_indices_async():
    """异步获取大盘指数"""
    codes = [idx['code'] for idx in MARKET_INDICES]
    names = {idx['code']: idx['name'] for idx in MARKET_INDICES}
    url = f"https://qt.gtimg.cn/q={','.join(codes)}"
    try:
        resp = yield async_client.fetch(url, request_timeout=5, validate_cert=False)
        text = resp.body.decode('gbk', errors='ignore')
    except Exception:
        return []

    result = []
    for code in codes:
        m = re.search(rf'v_{code}="([^"]*)"', text)
        if m:
            p = m.group(1).split('~')
            result.append({
                'code': code,
                'name': names[code],
                'price': float(p[3]) if len(p) > 3 else 0,
                'change': float(p[31]) if len(p) > 31 else 0,
                'changePercent': float(p[32]) if len(p) > 32 else 0,
            })
    return result


@tornado.gen.coroutine
def fetch_single_stock_orderbook(code):
    """获取单只股票的五档盘口（按需推送）"""
    prefix = 'sh' if code.startswith('6') else 'sz'
    full_code = f"{prefix}{code}"
    url = f"https://qt.gtimg.cn/q={full_code}"
    try:
        resp = yield async_client.fetch(url, request_timeout=REQUEST_TIMEOUT, validate_cert=False)
        text = resp.body.decode('gbk', errors='ignore')
    except Exception:
        return None
    m = re.search(rf'v_{full_code}="([^"]*)"', text)
    if not m:
        return None
    p = m.group(1).split('~')
    try:
        return {
            'code': code,
            'bids': [
                {'price': float(p[9]) if len(p) > 9 and p[9] else None, 'volume': int(p[10]) if len(p) > 10 and p[10] else None},
                {'price': float(p[11]) if len(p) > 11 and p[11] else None, 'volume': int(p[12]) if len(p) > 12 and p[12] else None},
                {'price': float(p[13]) if len(p) > 13 and p[13] else None, 'volume': int(p[14]) if len(p) > 14 and p[14] else None},
                {'price': float(p[15]) if len(p) > 15 and p[15] else None, 'volume': int(p[16]) if len(p) > 16 and p[16] else None},
                {'price': float(p[17]) if len(p) > 17 and p[17] else None, 'volume': int(p[18]) if len(p) > 18 and p[18] else None},
            ],
            'asks': [
                {'price': float(p[19]) if len(p) > 19 and p[19] else None, 'volume': int(p[20]) if len(p) > 20 and p[20] else None},
                {'price': float(p[21]) if len(p) > 21 and p[21] else None, 'volume': int(p[22]) if len(p) > 22 and p[22] else None},
                {'price': float(p[23]) if len(p) > 23 and p[23] else None, 'volume': int(p[24]) if len(p) > 24 and p[24] else None},
                {'price': float(p[25]) if len(p) > 25 and p[25] else None, 'volume': int(p[26]) if len(p) > 26 and p[26] else None},
                {'price': float(p[27]) if len(p) > 27 and p[27] else None, 'volume': int(p[28]) if len(p) > 28 and p[28] else None},
            ]
        }
    except (ValueError, IndexError):
        return None


# ==================== WebSocket处理 ====================
class StockWebSocket(tornado.websocket.WebSocketHandler):
    def check_origin(self, origin):
        return True

    def open(self):
        self.orderbook_code = None  # 该客户端订阅盘口的股票代码
        clients.add(self)
        print(f"客户端连接，当前: {len(clients)}")
        if stock_data:
            self.write_message(json.dumps({'type': 'stock_data', 'data': stock_data}, ensure_ascii=False))
        tornado.ioloop.IOLoop.current().add_callback(self.send_market)

    @tornado.gen.coroutine
    def send_market(self):
        market = yield fetch_market_indices_async()
        self.write_message(json.dumps({'type': 'market_data', 'data': market}, ensure_ascii=False))

    def on_message(self, message):
        try:
            msg = json.loads(message)
            action = msg.get('action')
            if action == 'refresh':
                tornado.ioloop.IOLoop.current().add_callback(self.do_refresh)
            elif action == 'subscribe_orderbook':
                self.orderbook_code = msg.get('code')
            elif action == 'unsubscribe_orderbook':
                self.orderbook_code = None
        except (json.JSONDecodeError, KeyError) as e:
            print(f"消息解析失败: {e}")

    @tornado.gen.coroutine
    def do_refresh(self):
        global stock_data, last_update
        stock_data = yield fetch_all_stocks_async(include_orderbook=False)
        last_update = datetime.now()
        broadcast_stock_data()

    def on_close(self):
        clients.discard(self)
        print(f"客户端断开，当前: {len(clients)}")


def broadcast_stock_data():
    """向所有客户端推送股票数据"""
    if not clients or not stock_data:
        return
    msg = json.dumps({'type': 'stock_data', 'data': stock_data}, ensure_ascii=False)
    for client in list(clients):
        try:
            client.write_message(msg)
        except tornado.websocket.WebSocketClosedError:
            clients.discard(client)
        except Exception:
            clients.discard(client)


# ==================== 定时任务 ====================
@tornado.gen.coroutine
def scheduled_fetch():
    """定时拉取行情并推送（增量推送+大盘指数+按需盘口）"""
    global stock_data, last_update, prev_stock_map
    while True:
        try:
            start = datetime.now()
            interval = get_push_interval()
            phase = get_market_phase()

            # 并发拉取股票（不含盘口）和大盘指数
            stock_data, market_data = yield [
                fetch_all_stocks_async(include_orderbook=False),
                fetch_market_indices_async()
            ]
            last_update = datetime.now()
            elapsed = (last_update - start).total_seconds()

            # 计算变化的股票（增量推送）
            changed_stocks = []
            current_map = {}
            for s in stock_data['stocks']:
                code = s['code']
                current_map[code] = s
                prev = prev_stock_map.get(code)
                if not prev or (
                    prev.get('latest') != s.get('latest') or
                    prev.get('changePercent') != s.get('changePercent') or
                    prev.get('volume') != s.get('volume') or
                    prev.get('amount') != s.get('amount')
                ):
                    changed_stocks.append(s)
            prev_stock_map = current_map

            # 向每个客户端推送（按需附加盘口数据）
            for client in list(clients):
                try:
                    stocks_to_send = changed_stocks
                    ob_code = getattr(client, 'orderbook_code', None)
                    orderbook_data = None
                    if ob_code:
                        orderbook_data = yield fetch_single_stock_orderbook(ob_code)
                    msg = {
                        'type': 'incremental_data',
                        'stocks': stocks_to_send,
                        'count': len(stocks_to_send),
                        'total': stock_data['count'],
                        'time': stock_data['time'],
                        'industryStats': stock_data['industryStats'],
                        'market': market_data,
                        'phase': phase,
                    }
                    if orderbook_data:
                        msg['orderbook'] = orderbook_data
                    client.write_message(json.dumps(msg, ensure_ascii=False))
                except tornado.websocket.WebSocketClosedError:
                    clients.discard(client)
                except Exception as e:
                    clients.discard(client)

            phase_label = {'trading': '交易中', 'break': '午休', 'closed': '休市'}[phase]
            print(f"[{last_update.strftime('%H:%M:%S')}] {phase_label} "
                  f"变化{len(changed_stocks)}/{stock_data['count']}只+大盘, "
                  f"耗时{elapsed:.2f}s, 连接{len(clients)}, "
                  f"下次{interval}s后")
        except Exception as e:
            print(f"拉取失败: {e}")
        yield tornado.gen.sleep(get_push_interval())


# ==================== 页面路由 ====================
class MainHandler(tornado.web.RequestHandler):
    def get(self):
        filepath = os.path.join(BASE_DIR, 'index_ws.html')
        with open(filepath, 'r', encoding='utf-8') as f:
            self.write(f.read())


# ==================== 启动 ====================
if __name__ == '__main__':
    print("=" * 50)
    print("A股主板选股筛选器 - 秒级实时推送服务器")
    print("=" * 50)

    STOCK_DATA = load_stock_data()
    if not STOCK_DATA['codes']:
        print("错误：没有股票代码数据")
        exit(1)

    print("首次拉取行情数据...")
    loop = tornado.ioloop.IOLoop.current()
    stock_data = loop.run_sync(lambda: fetch_all_stocks_async(include_orderbook=False))
    last_update = datetime.now()
    print(f"首次拉取完成: {stock_data['count']} 只股票")

    app = tornado.web.Application([
        (r'/', MainHandler),
        (r'/ws', StockWebSocket),
        (r'/index_ws.html', tornado.web.StaticFileHandler, {'path': BASE_DIR}),
    ])

    app.listen(PORT)
    print(f"\n服务器已启动: http://localhost:{PORT}")
    print(f"交易时段推送: {PUSH_INTERVAL}s | 午休: {PUSH_INTERVAL_BREAK}s | 休市: {PUSH_INTERVAL_CLOSED}s")
    print(f"并发数: {CONCURRENT_LIMIT} | 批量: {BATCH_SIZE}")
    print("按 Ctrl+C 停止\n")

    loop.add_callback(scheduled_fetch)

    try:
        loop.start()
    except KeyboardInterrupt:
        print("\n服务器已停止")
