#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""从 history.json 各快照的 CALLS.falsify/evidence 文本中抽取「可机器验证」的阈值判据，
生成 outputs/calls_ledger.json（预测账户 · 判据库）。

策略（保守，守「绝不编造」红线）：
  1) 分句：按 ；。或 切出 clause（或=任一支可独立触发）。
  2) 判 kind：按条件动词分 falsify(证伪观点)/confirm(确认观点)。
  3) 拆 AND 子条件：按 且、而， 切分；每条子条件尝试匹配指标正则。
  4) 仅当 clause 的所有子条件都能机器验证时才 machine_complete；
     含不可验证子条件（国债/净息差/医保/20日线/北向换榜/龙虎榜/商品价等）→ 标 needs_review，不结算。
  5) 全部 clause 均不可机器验证的 CALLS → status=needs_review；≥1 条 machine_complete → status=frozen。

指标口径（全部来自 history.json 自库真值）：
  sector_f  行业主力净流入(亿)         sectors[].f
  market_flow 全市场主力净流入(亿)      sum(sectors[].f)
  total_amt 两市成交额(亿)              strip 两市成交额
  index_chg 指数/风格涨跌幅(%)          indices/ladder/gv
  sector_p  行业涨跌幅(%)               sectors[].p
  up_count / limit_up / limit_down     strip
单位约定：万亿×10000 折成亿。
"""
import json, re, os

ROOT = os.path.dirname(os.path.abspath(__file__))
HIST = os.path.join(ROOT, "history.json")
OUT = os.path.join(ROOT, "calls_ledger.json")

# ---------- 名称解析表 ----------
SECTORS = ['农林牧渔','基础化工','钢铁','有色金属','电子','家用电器','食品饮料','纺织服饰','轻工制造',
           '医药生物','公用事业','交通运输','房地产','商贸零售','社会服务','综合','建筑材料','建筑装饰',
           '电力设备','国防军工','计算机','传媒','通信','银行','非银金融','汽车','机械设备','煤炭',
           '石油石化','环保','美容护理']
SEC_ALIAS = {
 '有色':'有色金属','非银':'非银金融','医药':'医药生物','军工':'国防军工','石化':'石油石化',
 '家电':'家用电器','食饮':'食品饮料','新能源':'电力设备','锂电':'电力设备','建筑':'建筑装饰',
 '建材':'建筑材料','交运':'交通运输','农业':'农林牧渔','农林':'农林牧渔','社服':'社会服务',
 '商贸':'商贸零售','纺服':'纺织服饰','轻工':'轻工制造','化工':'基础化工','公用':'公用事业',
 '机械':'机械设备','美容':'美容护理','环保':'环保','传媒':'传媒','通信':'通信','电子':'电子',
 '银行':'银行','煤炭':'煤炭','房地产':'房地产','综合':'综合','计算机':'计算机','汽车':'汽车','钢铁':'钢铁',
}
INDICES = ['上证指数','深证成指','创业板指','科创50','沪深300','中证2000','上证50','中证500','中证1000',
           '300成长','300价值','国证成长','国证价值','中证红利']
IDX_ALIAS = {'沪指':'上证指数','创业板':'创业板指','红利指数':'中证红利','中证红利指数':'中证红利','红利':'中证红利',
             '科创板':'科创50','大盘':'沪深300','指数':'上证指数'}  # 「指数」兜底指代沪指（长名优先，不会被具体指数抢先）
# IDX_MULTI：一个词对应多个指数（AND 语义，全部满足才算成立）
IDX_MULTI = {'双创': ['创业板指', '科创50'], '成长双创': ['创业板指', '科创50']}

# SEC_CONCEPT：概念/细分 → 申万一级。仅用于 sector_p（板块涨跌幅）解析，
# 不并入 find_sector，以免污染资金流判据（sector_f）的标的识别。
SEC_CONCEPT = {
    '半导体': '电子', '芯片': '电子', 'PCB': '电子', '元件': '电子', '消费电子': '电子',
    '光模块': '通信', '通信设备': '通信', '算力': '电子',
    'CXO': '医药生物', '创新药': '医药生物', '生物制品': '医药生物', '医疗服务': '医药生物',
    '短剧': '传媒', '影视': '传媒', '游戏': '传媒', '出版': '传媒',
    '白酒': '食品饮料', '啤酒': '食品饮料', '乳品': '食品饮料',
    '券商': '非银金融', '保险': '非银金融', '信托': '非银金融',
    '锂电': '电力设备', '光伏': '电力设备', '储能': '电力设备', '风电': '电力设备',
    '机器人': '机械设备', '工程机械': '机械设备', '军工电子': '国防军工',
    '煤炭开采': '煤炭', '油气': '石油石化', '贵金属': '有色金属', '工业金属': '有色金属',
    '白酒板块': '食品饮料', '电力': '公用事业', '燃气': '公用事业',
}

# 无法解析但「明显是有效语义条件」的关键词：命中即标 dropped，阻止 machine_complete。
# 目的：防止不可解析子条件被静默忽略，变相放宽 AND 判据（会放大触发率、制造虚假证伪）。
DROP_KW = ['主力','成交','涨停','跌停','上涨','下跌','净流入','净流出','净额','资金','板块','行业','指数',
           '家数','龙头','个股','连板','梯队','溢价','破位','开板','断板','扩散','分歧','外溢','退散','滞涨',
           '企稳','走强','转强','放大','萎缩','收复','站稳','反包','延续','修复','抱团','轮动','切换','回暖',
           '升温','降温','换仓','虹吸','杀跌','长上影','回落','回升','重回','跑赢','跑输','席位','游资',
           '申赎','赎回','息差','国债','收益率','估值','政策','会议','集采','医保','谈判','美联储','降息',
           '加息','汇率','美债','商品','油价','金价','铜价','锂价','硅料','期货','日线','均线','年线',
           '北向','陆股通','龙虎榜','天量','地量','缩量','放量','转','反弹','跌破','万亿','亿','%']

FALSIFY_VERBS = ['转负','转跌','收跌','跌破','缩量','回落','分化','退散','走弱','净流出','流出','领跌','夭折','领跌','不及预期','滞涨','走弱']
CONFIRM_VERBS = ['转正','站稳','收复','回升','重回','反弹','放量','领涨','走强','净流入','流入','升回','超配','反包','确认']

def find_sector(text):
    """返回文中出现的行业标准名列表（含别名、含/分隔多目标）。"""
    found = []
    # 先按别名（短的）匹配，避免子串误配：长名优先
    for name in sorted(SECTORS, key=len, reverse=True):
        if name in text and name not in found:
            found.append(name)
    for al, std in SEC_ALIAS.items():
        if al in text and std not in found:
            found.append(std)
    return found

def find_index(text):
    for name in sorted(INDICES, key=len, reverse=True):
        if name in text:
            return name
    for al, std in IDX_ALIAS.items():
        if al in text:
            return std
    return None

def find_index_multi(text):
    """返回多目标指数名列表（如「双创」→[创业板指,科创50]）；无则返回 []。"""
    out = []
    for al, stds in IDX_MULTI.items():
        if al in text:
            for s in stds:
                if s not in out:
                    out.append(s)
    return out

def sectors_by_position(text):
    """按在文中出现的先后返回行业名（用于「板块」泛指指代消解：取最先出现者为主行业）。"""
    hits = []
    for name in SECTORS:
        i = text.find(name)
        if i >= 0:
            hits.append((i, name))
    for al, std in SEC_ALIAS.items():
        i = text.find(al)
        if i >= 0:
            hits.append((i, std))
    for al, std in SEC_CONCEPT.items():
        i = text.find(al)
        if i >= 0:
            hits.append((i, std))
    out = []
    for _, n in sorted(hits):
        if n not in out:
            out.append(n)
    return out

def find_concept_sector(text):
    """概念/细分词 → 申万一级行业列表（仅用于 sector_p）。长词优先避免子串误配。"""
    out = []
    for al in sorted(SEC_CONCEPT, key=len, reverse=True):
        std = SEC_CONCEPT[al]
        if al in text and std not in out:
            out.append(std)
    return out

def num(s):
    try:
        return float(s)
    except Exception:
        return None

# ---------- 子条件 → 指标规则 ----------
def match_cond(phrase, ctx_secs=None, ctx_all=False):
    """尝试把一个子条件短语解析成一条指标规则 dict；解析不出返回 None。
    ctx_secs：用于「板块」泛指的指代消解的行业池。
    ctx_all=True → 池内行业全部纳入（AND，更保守）；否则只取主行业（池首项）。"""
    p = phrase

    # 0) 外部变量（自库无，须查 external_history.json；只抽有明确指标名+明确阈值者）
    # 0.1 十年期国债收益率：上行突破 X% / 跌破 X%
    if re.search(r'(?:十|10)\s*年期国债收益率', p) or re.search(r'国债收益率', p):
        mu = re.search(r'(?:上行|突破|升破|站上|超过|高于|回到|回升至)\s*(\d+\.?\d*)\s*%', p)
        md = re.search(r'(?:跌破|回落至|低于|下行至|跌至)\s*(\d+\.?\d*)\s*%', p)
        if mu:
            return {'metric': 'cn10y', 'target': '10年国债', 'op': '>', 'threshold': num(mu.group(1)), 'src': phrase}
        if md:
            return {'metric': 'cn10y', 'target': '10年国债', 'op': '<', 'threshold': num(md.group(1)), 'src': phrase}
        return None
    # 0.2 黄金/金价（含沪金、COMEX 金价）；只认有明确阈值方向者
    if re.search(r'(金价|黄金价格|沪金|COMEX黄金)', p):
        md = re.search(r'(?:回落|跌破|下行|走弱)[^0-9]{0,6}(\d+\.?\d*)', p)
        mu = re.search(r'(?:突破|站上|升破|走强)[^0-9]{0,6}(\d+\.?\d*)', p)
        if md:
            return {'metric': 'gold_cn', 'target': '沪金', 'op': '<', 'threshold': num(md.group(1)), 'src': phrase}
        if mu:
            return {'metric': 'gold_cn', 'target': '沪金', 'op': '>', 'threshold': num(mu.group(1)), 'src': phrase}
        return None
    # 0.3 铜价
    if re.search(r'(铜价|沪铜|LME铜|金属价格)', p):
        md = re.search(r'(?:回落|跌破|下行|走弱)[^0-9]{0,6}(\d+\.?\d*)', p)
        mu = re.search(r'(?:企稳|反弹|突破|走强)[^0-9]{0,6}(\d+\.?\d*)', p)
        if md:
            return {'metric': 'copper_cn', 'target': '沪铜', 'op': '<', 'threshold': num(md.group(1)), 'src': phrase}
        if mu:
            return {'metric': 'copper_cn', 'target': '沪铜', 'op': '>', 'threshold': num(mu.group(1)), 'src': phrase}
        return None
    # 0.4 人民币汇率
    if re.search(r'(人民币汇率|汇率|人民币中间价)', p):
        mu = re.search(r'(?:贬值|突破|上行至|升至)\s*(\d+\.?\d*)', p)
        md = re.search(r'(?:升值|回落至|跌至|下行至)\s*(\d+\.?\d*)', p)
        if mu:
            return {'metric': 'usdcny_fix', 'target': 'USDCNY', 'op': '>', 'threshold': num(mu.group(1)), 'src': phrase}
        if md:
            return {'metric': 'usdcny_fix', 'target': 'USDCNY', 'op': '<', 'threshold': num(md.group(1)), 'src': phrase}
        return None

    # 1) 两市成交额（万亿/亿）
    m = re.search(r'(\d+\.?\d*)\s*万亿', p)
    if m and ('成交' in p or '缩量' in p or '放量' in p or '两市' in p):
        thr = num(m.group(1)) * 10000
        if ('以下' in p) or ('跌破' in p) or ('缩量至' in p) or ('低于' in p):
            return {'metric':'total_amt','target':'两市','op':'<','threshold':thr,'src':phrase}
        if ('以上' in p) or ('重回' in p) or ('回升至' in p) or ('放量至' in p) or ('高于' in p):
            return {'metric':'total_amt','target':'两市','op':'>','threshold':thr,'src':phrase}
        return None

    # 2) 涨停家数（先剔除「连续N日」窗口词，防止窗口数字 2 被误当阈值）
    p2 = re.sub(r'连续\d+日', '', p)
    m = re.search(r'涨停[^0-9]{0,6}(\d+)', p2)
    if m:
        thr = num(m.group(1))
        if ('以下' in p) or ('回落至' in p) or ('跌破' in p) or ('低于' in p):
            return {'metric':'limit_up','target':'涨停','op':'<','threshold':thr,'src':phrase}
        if re.search(r'涨停\s*[>＞超过]', p) or ('以上' in p):
            return {'metric':'limit_up','target':'涨停','op':'>','threshold':thr,'src':phrase}
        return {'metric':'limit_up','target':'涨停','op':'>','threshold':thr,'src':phrase}

    # 3) 跌停：回落至个位数 → <10；扩散至 N 只 → >=N
    if '跌停' in p and '个位数' in p:
        return {'metric':'limit_down','target':'跌停','op':'<','threshold':10,'src':phrase}
    m = re.search(r'跌停[^0-9]{0,8}(\d+)\s*\+?', p)
    if m:
        thr = num(m.group(1))
        return {'metric':'limit_down','target':'跌停','op':'>=','threshold':thr,'src':phrase}

    # 4) 上涨家数（重回/回升至/超过 N）
    m = re.search(r'上涨家数\s*(?:重回|回升至|回到|超过|大于|[>＞])\s*(\d+)', p)
    if m:
        return {'metric':'up_count','target':'上涨','op':'>','threshold':num(m.group(1)),'src':phrase}

    # 5) 全市场主力净流出/流入 > X 亿（无行业前缀）
    m = re.search(r'主力净流出\s*[>＞]\s*(\d+\.?\d*)\s*亿', p)
    if m and not find_sector(p):
        return {'metric':'market_flow','target':'全市场','op':'<','threshold':-num(m.group(1)),'src':phrase}

    # 5.5) 全市场主力净流入转正（无行业前缀，如「主力净流入转正」）
    if '净流入转正' in p and not find_sector(p):
        return {'metric':'market_flow','target':'全市场','op':'>','threshold':0,'src':phrase}

    # 6) 行业主力净流入转负/转正/流出/流入（有行业前缀）
    secs = find_sector(p)
    if secs and ('主力' in p or '净流入' in p or '净流出' in p):
        # 显式阈值：（<-5亿）/（<X亿）
        mth = re.search(r'[（(]\s*<\s*(-?\d+\.?\d*)\s*亿\s*[）)]', p)
        # 显式操作符优先于「净流入/净流出」关键词默认方向（修 v1 把「净流入<0」误判为 >0）
        mexp = re.search(r'主力净流入\s*(<=|>=|<|＜|>|＞)\s*([+-]?\d+(?:\.\d+)?)', p)
        if mexp:
            op = '<' if mexp.group(1).startswith('<') else '>'
            rules = [{'metric':'sector_f','target':s,'op':op,'threshold':num(mexp.group(2)),'src':phrase} for s in secs]
            return rules if len(rules) > 1 else rules[0]
        # 「净流出…单日破X亿/破X亿」= 流出规模超 X → f < -X
        mbreak = re.search(r'(?:单日)?破\s*(\d+\.?\d*)\s*亿', p)
        if mbreak and ('净流出' in p or '流出' in p):
            rules = [{'metric':'sector_f','target':s,'op':'<','threshold':-num(mbreak.group(1)),'src':phrase} for s in secs]
            return rules if len(rules) > 1 else rules[0]
        # 「净流入…回落至X亿以下」= 流入收敛至 X 以下 → f < X（转弱）
        mfall = re.search(r'回落至\s*(\d+\.?\d*)\s*亿(?:以内|以下)', p)
        if mfall and ('净流入' in p or '不能延续' in p):
            rules = [{'metric':'sector_f','target':s,'op':'<','threshold':num(mfall.group(1)),'src':phrase} for s in secs]
            return rules if len(rules) > 1 else rules[0]
        # 「净流出收窄至<-30亿」= 流出规模收敛到 30 亿以内 → f > -30（改善信号）
        mnarrow2 = re.search(r'净流出收窄至\s*[<＜]\s*(-?\d+\.?\d*)\s*亿', p)
        if mnarrow2:
            rules = [{'metric':'sector_f','target':s,'op':'>','threshold':num(mnarrow2.group(1)),'src':phrase} for s in secs]
            return rules if len(rules) > 1 else rules[0]
        # 「净流出收窄至X亿以内/以下」= 流出规模收敛 → f > -X（反转/改善信号）
        mnarrow = re.search(r'净流出收窄至\s*(\d+\.?\d*)\s*亿(?:以内|以下)', p)
        if mnarrow:
            rules = [{'metric':'sector_f','target':s,'op':'>','threshold':-num(mnarrow.group(1)),'src':phrase} for s in secs]
            return rules if len(rules) > 1 else rules[0]
        # 「净流出<X亿」= 流出低于 X（改善）→ f > -X
        mless = re.search(r'净流出\s*[<＜]\s*(\d+\.?\d*)\s*亿', p)
        if mless:
            rules = [{'metric':'sector_f','target':s,'op':'>','threshold':-num(mless.group(1)),'src':phrase} for s in secs]
            return rules if len(rules) > 1 else rules[0]
        # 「收窄」但无明确阈值 → 语义为流出减少(改善信号)，严禁错抽为继续流出(<0)；丢弃不猜
        if '收窄' in p:
            return None
        if '转负' in p:
            thr = mth.group(1) if mth else '0'
            rules = [{'metric':'sector_f','target':s,'op':'<','threshold':num(thr),'src':phrase} for s in secs]
            return rules if len(rules) > 1 else rules[0]
        if '转正' in p:
            thr = mth.group(1) if mth else '0'
            rules = [{'metric':'sector_f','target':s,'op':'>','threshold':num(thr),'src':phrase} for s in secs]
            return rules if len(rules) > 1 else rules[0]
        if '净流出' in p or ('流出' in p):
            rules = [{'metric':'sector_f','target':s,'op':'<','threshold':0,'src':phrase} for s in secs]
            return rules if len(rules) > 1 else rules[0]
        if '净流入' in p or ('流入' in p):
            rules = [{'metric':'sector_f','target':s,'op':'>','threshold':0,'src':phrase} for s in secs]
            return rules if len(rules) > 1 else rules[0]

    # 6.5) 行业/板块涨跌幅 sector_p（自库 sectors[].p 可算；不含「亿」以与资金判据区分）
    if '亿' not in p:
        secs_p = list(find_sector(p))
        for s in find_concept_sector(p):
            if s not in secs_p:
                secs_p.append(s)
        # 「板块」泛指 → 指代消解：取本条 CALLS 主行业（文中最先出现者），并打 inferred 标记供审计
        inferred = False
        if not secs_p and ('板块' in p or '该链' in p) and ctx_secs:
            secs_p = list(ctx_secs) if ctx_all else [ctx_secs[0]]
            inferred = True
        if secs_p:
            def mk(s_, op_, th_):
                return [{'metric':'sector_p','target':x,'op':op_,'threshold':th_,'src':phrase,
                         **({'inferred':True,'ctx':ctx_secs} if inferred else {})} for x in s_]
            # 「板块单日<-2%」「XX板块单日<-2%」
            mpct = re.search(r'[<＜]\s*(-?\d+\.?\d*)\s*%', p)
            if mpct and ('单日' in p or '板块' in p or '涨幅' in p or '跌幅' in p):
                rules = mk(secs_p, '<', num(mpct.group(1)))
                return rules if len(rules) > 1 else rules[0]
            # 「单日涨幅收窄至1%以内」= 涨幅收敛到阈值以下
            mnar = re.search(r'(?:涨幅|涨幅)?(?:收窄|回落|缩小)至\s*(\d+\.?\d*)\s*%(?:以内|以下)', p)
            if mnar:
                rules = mk(secs_p, '<', num(mnar.group(1)))
                return rules if len(rules) > 1 else rules[0]
            # 「XX止跌转强/转涨/走强」= 行业涨跌幅转正
            if any(k in p for k in ['转强','止跌回升','转涨','企稳回升','走强','止跌','收红','收阳']):
                rules = mk(secs_p, '>', 0)
                return rules if len(rules) > 1 else rules[0]
            # 「XX转跌/转弱/收跌/走弱」= 行业涨跌幅转负
            if any(k in p for k in ['转跌','转弱','收跌','走弱','下跌','转负','冲高回落']):
                rules = mk(secs_p, '<', 0)
                return rules if len(rules) > 1 else rules[0]

    # 7) 指数转跌/收跌/反弹超N%/单日<N%（含「双创」等多目标）
    idx_multi = find_index_multi(p)
    if idx_multi:
        m = re.search(r'反弹(?:超过|超)?\s*(\d+\.?\d*)\s*%', p)
        if m:
            return [{'metric':'index_chg','target':t,'op':'>','threshold':num(m.group(1)),'src':phrase} for t in idx_multi]
        m = re.search(r'[<＜]\s*(-?\d+\.?\d*)\s*%', p)
        if m:
            return [{'metric':'index_chg','target':t,'op':'<','threshold':num(m.group(1)),'src':phrase} for t in idx_multi]
        if any(k in p for k in ['转跌','收跌','转弱']):
            return [{'metric':'index_chg','target':t,'op':'<','threshold':0,'src':phrase} for t in idx_multi]
        if any(k in p for k in ['转涨','收涨','走强','止跌回升','反弹']):
            return [{'metric':'index_chg','target':t,'op':'>','threshold':0,'src':phrase} for t in idx_multi]
        return None
    idx = find_index(p)
    if idx:
        m = re.search(r'反弹(?:超过|超)?\s*(\d+\.?\d*)\s*%', p)
        if m:
            return {'metric':'index_chg','target':idx,'op':'>','threshold':num(m.group(1)),'src':phrase}
        m = re.search(r'<\s*(-?\d+\.?\d*)\s*%', p)  # 单日<-1%
        if m:
            return {'metric':'index_chg','target':idx,'op':'<','threshold':num(m.group(1)),'src':phrase}
        if ('转跌' in p) or ('收跌' in p) or ('转弱' in p) or ('转负' in p) or ('冲高回落' in p):
            return {'metric':'index_chg','target':idx,'op':'<','threshold':0,'src':phrase}
        if ('转涨' in p) or ('收涨' in p) or ('走强' in p) or ('转强' in p) \
           or ('止跌回升' in p) or ('企稳回升' in p) or ('止跌' in p):
            return {'metric':'index_chg','target':idx,'op':'>','threshold':0,'src':phrase}
    return None

BREAKS_KW = ['证伪','失效','夭折','终止','终结','退潮','回落','休整','打回','降为观察','降级','减仓']
HOLDS_KW  = ['确认','维持','延续','成立','持有','加仓','低吸','升回','重新介入','重新关注','行情延续','可重新','兑现','站稳']

def clause_kind(clause):
    """按「结论主题动词」判 kind（相对观点本身，方向无关）：
    结论=观点破裂(证伪/失效/夭折/降级…) → falsify；结论=观点成立(确认/维持/延续…) → confirm。
    无明确结论动词时回退到条件动词。"""
    if any(k in clause for k in BREAKS_KW):
        return 'falsify'
    if any(k in clause for k in HOLDS_KW):
        return 'confirm'
    if any(v in clause for v in ['转正','收复','回升','重回','反弹','领涨','走强','净流入','流入','超配','反包']):
        return 'confirm'
    return 'falsify'

def strip_conclusion(clause):
    """剥离结论尾段：「若<条件>，则/说明/即为/须/应…<结论>」——结论不是条件，
    不参与 machine_complete 判定，否则会被误标 dropped 而冤枉整条判据。"""
    m = re.search(r'[，,]\s*(?:则|说明|即为|须|应|可|意味|表明|视为|代表|是)', clause)
    if m:
        head = clause[:m.start()].strip()
        if len(head) >= 4:
            return head
    return clause

def parse_clause(clause, ctx_secs=None):
    """解析一个 clause：返回 (kind, window, conds, machine_complete, dropped)"""
    kind = clause_kind(clause)
    mw = re.search(r'连续\s*(\d+)\s*日', clause)
    window = int(mw.group(1)) if mw else 1

    # 拆 AND 子条件（只在「条件段」上拆，结论段已剥离）
    subs = re.split(r'[且、而，]', strip_conclusion(clause))
    conds, dropped, plate_subs = [], [], []
    for sub in subs:
        sub = sub.strip(' ，。；、的是则若')
        if not sub or len(sub) < 3:
            continue
        # 「板块/该链」泛指：一律延后到回填阶段统一指代消解（优先用同 clause 的行业目标集）
        if '板块' in sub or '该链' in sub:
            plate_subs.append(sub)
            continue
        r = match_cond(sub, ctx_secs)
        if r is None:
            # 该子条件不可机器验证。
            # 只要它「明显是有效语义条件」（含任一 DROP_KW 或可识别标的），就必须标 dropped，
            # 以阻止 machine_complete —— 防止不可解析子条件被静默忽略、变相放宽 AND 判据。
            if any(k in sub for k in DROP_KW) or find_sector(sub) or find_index(sub) \
               or find_index_multi(sub) or find_concept_sector(sub):
                dropped.append(sub)
            continue
        if isinstance(r, list):
            conds.extend(r)
        else:
            conds.append(r)

    # 回填「板块/该链」泛指：优先用同 clause 内已解析出的行业目标集（与资金判据保持一致），
    # 否则退回本条 CALLS 主行业。仍解析不出则维持 dropped。
    if plate_subs:
        sec_targets = []
        for c in conds:
            if c.get('metric') in ('sector_f', 'sector_p') and c.get('target') not in sec_targets:
                sec_targets.append(c['target'])
        pool = sec_targets or (ctx_secs or [])
        for sub in plate_subs:
            r = match_cond(sub, pool, ctx_all=True) if pool else None
            if r is None:
                dropped.append(sub)  # 无法指代消解 → 标 dropped，绝不静默忽略
                continue
            conds.extend(r if isinstance(r, list) else [r])

    machine_complete = (len(conds) > 0 and len(dropped) == 0)
    return kind, window, conds, machine_complete, dropped

# ---------- Parser v2: explicit annotations + operator normalization ----------
def normalize_expr(text):
    """Normalize presentation artifacts without changing the frozen source text."""
    text = str(text).replace('−', '-').replace('–', '-').replace('—', '-')
    text = text.replace('＞', '>').replace('＜', '<').replace('≤', '<=').replace('≥', '>=')
    text = re.sub(r'\s*(<=|>=|<|>|=)\s*', r'\1', text)
    return text


def strip_parser_meta(clause):
    """Remove explicit non-machine commentary, not substantive conditions."""
    text = re.sub(r'另需观察[^；。]*(?:事件项不参与机器结算|不参与机器结算)[^；。]*', '', clause)
    text = re.sub(r'该阈值可机器验证[^；。]*', '', text)
    return text.strip(' ，。；')


def split_and_top(text):
    """Split AND only at top level; parentheses remain intact."""
    parts, start, depth = [], 0, 0
    for i, ch in enumerate(text):
        if ch in '（(':
            depth += 1
        elif ch in '）)':
            depth = max(0, depth - 1)
        elif depth == 0 and ch in '且、而，,':
            parts.append(text[start:i])
            start = i + 1
    parts.append(text[start:])
    return [p.strip(' ，。；、的是则若') for p in parts if p.strip(' ，。；、的是则若')]


def _rules_for_sectors(metric, sectors, op, threshold, src, inferred=False):
    rules = []
    for sector in sectors:
        rule = {'metric': metric, 'target': sector, 'op': op, 'threshold': threshold, 'src': src}
        if inferred:
            rule.update({'inferred': True})
        rules.append(rule)
    return rules


def match_cond_v2(phrase, ctx_secs=None):
    """Conservative v2 matcher. Returns (rule|list|None, reasons)."""
    p = normalize_expr(strip_parser_meta(phrase))
    reasons = []

    # 1) Explicit machine annotations are authoritative when present.
    explicit = []
    patterns = {
        'sector_f': r'sector_f(<=|>=|<|>|=)(-?\d+(?:\.\d+)?)',
        'sector_p': r'sector_p(<=|>=|<|>|=)(-?\d+(?:\.\d+)?)',
        'total_amt': r'total_amt(<=|>=|<|>|=)(-?\d+(?:\.\d+)?)',
        'up_count': r'up_count(<=|>=|<|>|=)(-?\d+(?:\.\d+)?)',
        'northbound_amount': r'northbound(?:|_amount)(<=|>=|<|>|=)(-?\d+(?:\.\d+)?)',
    }
    for metric, pattern in patterns.items():
        for match in re.finditer(pattern, p, flags=re.I):
            explicit.append((metric, match.group(1), float(match.group(2))))
    if explicit:
        sectors = find_sector(p)
        inferred = False
        if not sectors and ctx_secs and len(ctx_secs) == 1:
            sectors = list(ctx_secs)
            inferred = True
        rules = []
        for metric, op, threshold in explicit:
            if metric in ('sector_f', 'sector_p'):
                if not sectors:
                    return None, ['explicit_sector_annotation_without_target']
                rules.extend(_rules_for_sectors(metric, sectors, op, threshold, phrase, inferred))
            else:
                target = {'total_amt': '两市', 'up_count': '上涨', 'northbound_amount': '北向成交'}[metric]
                rules.append({'metric': metric, 'target': target, 'op': op, 'threshold': threshold, 'src': phrase})
        # "并收红" is an additional sector_p condition, not optional commentary.
        if '并收红' in p and sectors:
            rules.extend(_rules_for_sectors('sector_p', sectors, '>', 0, phrase, inferred))
        reasons.append('explicit_metric_annotation')
        return (rules if len(rules) > 1 else rules[0]), reasons

    # 2) Market turnover with direct operators or common directional wording.
    m = re.search(r'(?:两市)?成交(?:额)?(?:跌破|低于|<)(\d+\.?\d*)万亿', p)
    if m:
        return {'metric': 'total_amt', 'target': '两市', 'op': '<', 'threshold': float(m.group(1)) * 10000, 'src': phrase}, ['operator_normalization']
    m = re.search(r'(?:两市)?成交(?:额)?>(\d+\.?\d*)万亿', p)
    if m:
        return {'metric': 'total_amt', 'target': '两市', 'op': '>', 'threshold': float(m.group(1)) * 10000, 'src': phrase}, ['operator_normalization']
    m = re.search(r'成交(?:回升至|重回|升回)(\d+\.?\d*)万亿(?:以上|\+)', p)
    if m:
        return {'metric': 'total_amt', 'target': '两市', 'op': '>', 'threshold': float(m.group(1)) * 10000, 'src': phrase}, ['directional_threshold']

    # 3) Advance/decline counts.
    m = re.search(r'上涨家数(?:(?:回落至|低于)\s*<?|<)(\d+)', p)
    if m:
        return {'metric': 'up_count', 'target': '上涨', 'op': '<', 'threshold': float(m.group(1)), 'src': phrase}, ['operator_normalization']
    m = re.search(r'上涨家数>(\d+)', p)
    if m:
        return {'metric': 'up_count', 'target': '上涨', 'op': '>', 'threshold': float(m.group(1)), 'src': phrase}, ['operator_normalization']
    m = re.search(r'上涨家数(?:跌破|降至)(\d+)', p)
    if m:
        return {'metric': 'up_count', 'target': '上涨', 'op': '<', 'threshold': float(m.group(1)), 'src': phrase}, ['directional_threshold']

    # 4) Limit-up count: "降至<40" must be <, never the legacy default >.
    m = re.search(r'涨停家数(?:连续\d+日)?(?:回升至|维持在|回到|超过|大于|升破|重回)\s*(\d+)\s*家?(?:以上|\+)', p)
    if m:
        return {'metric': 'limit_up', 'target': '涨停', 'op': '>', 'threshold': float(m.group(1)), 'src': phrase}, ['operator_normalization']
    m = re.search(r'涨停家数(?:连续\d+日)?(?:降至|回落至|低于|跌破)\s*(\d+)\s*家?(?:以下|以内)?', p)
    if m:
        return {'metric': 'limit_up', 'target': '涨停', 'op': '<', 'threshold': float(m.group(1)), 'src': phrase}, ['operator_normalization']
    m = re.search(r'涨停家数(?:(?:降至|回落至|低于)\s*<?|<)(\d+)', p)
    if m:
        return {'metric': 'limit_up', 'target': '涨停', 'op': '<', 'threshold': float(m.group(1)), 'src': phrase}, ['operator_normalization']
    m = re.search(r'涨停家数>(\d+)', p)
    if m:
        return {'metric': 'limit_up', 'target': '涨停', 'op': '>', 'threshold': float(m.group(1)), 'src': phrase}, ['operator_normalization']

    # 5) Northbound turnover.
    m = re.search(r'北向成交总额(?:跌破|低于|<)(\d+\.?\d*)亿', p)
    if m:
        return {'metric': 'northbound_amount', 'target': '北向成交', 'op': '<', 'threshold': float(m.group(1)), 'src': phrase}, ['directional_threshold']

    # 6) Sector flow / sector price with direct operators.
    sectors = find_sector(p)
    inferred = False
    if not sectors and ('板块' in p or '该链' in p) and ctx_secs:
        sectors = list(ctx_secs)
        inferred = True
    if sectors:
        m = re.search(r'主力净流入(?:连续\d+日)?(?:转负|转正)?[（(]?(<=|>=|<|>)([+-]?\d+(?:\.\d+)?)亿', p)
        if m:
            rules = _rules_for_sectors('sector_f', sectors, m.group(1), float(m.group(2)), phrase, inferred)
            return (rules if len(rules) > 1 else rules[0]), ['operator_normalization']
        m = re.search(r'主力净流出(?:连续\d+日)?收窄至[<＜]([+-]?\d+(?:\.\d+)?)亿', p)
        if m:
            rules = _rules_for_sectors('sector_f', sectors, '>', float(m.group(1)), phrase, inferred)
            if '并收红' in p:
                rules.extend(_rules_for_sectors('sector_p', sectors, '>', 0, phrase, inferred))
            return (rules if len(rules) > 1 else rules[0]), ['directional_threshold']
        m = re.search(r'(?:板块|行业)?单日(涨幅|跌幅)?(<=|>=|<|>)([+-]?\d+(?:\.\d+)?)%', p)
        if m:
            direction, op, threshold = m.group(1), m.group(2), float(m.group(3))
            if direction == '跌幅':
                if op in ('>', '>='):
                    op = '<' if op == '>' else '<='
                    threshold = -threshold
                elif op in ('<', '<='):
                    op = '>' if op == '<' else '>='
                    threshold = -threshold
            rules = _rules_for_sectors('sector_p', sectors, op, threshold, phrase, inferred)
            return (rules if len(rules) > 1 else rules[0]), ['operator_normalization']
        if '并收红' in p or '收红' in p:
            rules = _rules_for_sectors('sector_p', sectors, '>', 0, phrase, inferred)
            return (rules if len(rules) > 1 else rules[0]), ['directional_threshold']

    # 7) Index conditions with direct operators or "连续N日收红".
    indices = find_index_multi(p)
    if not indices:
        idx = find_index(p)
        indices = [idx] if idx else []
    if indices:
        m = re.search(r'单日(涨幅|跌幅)?(<=|>=|<|>)([+-]?\d+(?:\.\d+)?)%', p)
        if m:
            direction, op, threshold = m.group(1), m.group(2), float(m.group(3))
            if direction == '跌幅':
                if op in ('>', '>='):
                    op = '<' if op == '>' else '<='
                    threshold = -threshold
                elif op in ('<', '<='):
                    op = '>' if op == '<' else '>='
                    threshold = -threshold
            rules = [{'metric': 'index_chg', 'target': idx, 'op': op, 'threshold': threshold, 'src': phrase} for idx in indices]
            return (rules if len(rules) > 1 else rules[0]), ['operator_normalization']
        if '收红' in p or '收涨' in p:
            rules = [{'metric': 'index_chg', 'target': idx, 'op': '>', 'threshold': 0, 'src': phrase} for idx in indices]
            return (rules if len(rules) > 1 else rules[0]), ['directional_threshold']

    return None, reasons


def parse_clause_v2(clause, ctx_secs=None):
    """Return (kind, window, conds, machine_complete, dropped, salvage_reasons)."""
    parse_text = normalize_expr(strip_parser_meta(clause))
    kind = clause_kind(parse_text)
    mw = re.search(r'连续\s*(\d+)\s*日', parse_text)
    window = int(mw.group(1)) if mw else 1
    subs = split_and_top(strip_conclusion(parse_text))
    conds, dropped, reasons, plate_subs = [], [], [], []
    for sub in subs:
        if len(sub) < 3:
            continue
        if ('板块' in sub or '该链' in sub) and not find_sector(sub) and not find_concept_sector(sub):
            plate_subs.append(sub)
            continue
        rule, why = match_cond_v2(sub, ctx_secs)
        if rule is None:
            rule = match_cond(sub, ctx_secs)
        if rule is None:
            if any(k in sub for k in DROP_KW) or find_sector(sub) or find_index(sub) or find_index_multi(sub) or find_concept_sector(sub):
                dropped.append(sub)
            continue
        reasons.extend(why)
        conds.extend(rule if isinstance(rule, list) else [rule])
    if plate_subs:
        sec_targets = []
        for cond in conds:
            if cond.get('metric') in ('sector_f', 'sector_p') and cond.get('target') not in sec_targets:
                sec_targets.append(cond['target'])
        pool = sec_targets or (ctx_secs or [])
        for sub in plate_subs:
            rule, why = match_cond_v2(sub, pool) if pool else (None, [])
            if rule is None:
                dropped.append(sub)
                continue
            reasons.extend(why)
            conds.extend(rule if isinstance(rule, list) else [rule])
    return kind, window, conds, bool(conds and not dropped), dropped, sorted(set(reasons))


def split_clauses(falsify):
    """按 ；。或 切 clause，但**不拆括号内**的或（如「回落至20亿以下或转负」）。
    用位置映射：masked 与原字等长，分隔位置即原字位置。"""
    masked = []
    depth = 0
    for ch in falsify:
        if ch in '（(':
            depth += 1
        elif ch in '）)':
            depth = max(0, depth - 1)
        masked.append(ch if depth == 0 else '\x00')
    masked = ''.join(masked)
    seps = [(m.start(), m.end()) for m in re.finditer(r'[；。]|或(?![否])', masked)]
    parts, prev = [], 0
    for st, en in seps:
        parts.append(falsify[prev:st]); prev = en
    parts.append(falsify[prev:])
    return [c.strip() for c in parts if c and len(c.strip()) >= 4]

def direction_of(call):
    rate = call.get('rate') or ''
    for d in ['超配','关注','增持','持有','观察','规避','回避','减仓','中性','防御']:
        if rate.startswith(d) or (' · ' in rate and rate.split(' · ')[0] == d):
            return d
    head = rate.split(' · ')[0] if rate else '未知'
    return head[:4] if head else '未知'

def main():
    h = json.load(open(HIST, encoding='utf-8'))
    rules_out = []
    n_frozen = n_needs = 0
    for s in h['snapshots']:
        date = s['date']
        for c in s.get('calls', []):
            call_id = f"{date}#{c.get('no')}"
            falsify = c.get('falsify') or ''
            # 上下文行业：用于「板块」泛指的指代消解（须唯一才生效）
            ctx_text = (c.get('title') or '') + ' ' + ' '.join(c.get('tags') or [])
            ctx_secs = sectors_by_position(ctx_text)
            v1_clauses = []
            for cl in split_clauses(falsify):
                kind, window, conds, complete, dropped = parse_clause(cl, ctx_secs)
                if conds or dropped:
                    v1_clauses.append({'kind':kind,'window':window,'conds':conds,
                                       'machine_complete':complete,'dropped':dropped,'text':cl})
            v1_status = 'frozen' if any(cl['machine_complete'] for cl in v1_clauses) else 'needs_review'

            clauses = []
            salvage_reasons = []
            for cl in split_clauses(falsify):
                kind, window, conds, complete, dropped, reasons = parse_clause_v2(cl, ctx_secs)
                if conds or dropped:
                    clauses.append({'kind':kind,'window':window,'conds':conds,
                                    'machine_complete':complete,'dropped':dropped,'text':cl})
                salvage_reasons.extend(reasons)
            machine_clauses = [cl for cl in clauses if cl['machine_complete']]
            status = 'frozen' if machine_clauses else 'needs_review'
            if status == 'frozen': n_frozen += 1
            else: n_needs += 1
            rule = {
                'call_id': call_id, 'date': date, 'no': c.get('no'),
                'direction': direction_of(c), 'tags': c.get('tags'),
                'title': (c.get('title') or '')[:80],
                'falsify_text': falsify,
                'clauses': clauses,
                'status': status,
                'parser_version': 2,
                'v1_status': v1_status,
            }
            if v1_status == 'needs_review' and status == 'frozen':
                rule['salvage_reason'] = sorted(set(salvage_reasons)) or ['parser_v2']
            rules_out.append(rule)

    # P2 加固：仅重跑判据抽取时保留既有结算历史，避免 settlements 中间态被清空
    old_settlements, old_settle_stats = [], None
    if os.path.exists(OUT):
        try:
            with open(OUT, encoding='utf-8') as f:
                old = json.load(f)
            old_settlements = old.get('settlements', [])
            old_settle_stats = old.get('settle_stats')
        except Exception:
            pass
    ledger = {
        'schemaVersion': 2,
        'parser_version': 2,
        'note': '预测账户判据库。仅 status=frozen 且 clause.machine_complete=true 的判据参与自动结算；'
                'needs_review 含不可机器验证条件（国债/净息差/医保/20日线/北向换榜/龙虎榜/商品价等），'
                '须人工复核或补外部数据源，绝不编造。判据以发布日 falsify 原文冻结，事后不得改判据。'
                'parser v2仅机械解析显式指标注解、规范操作符并修复拆分顺序，不改变falsify原文。',
        'generated_from': 'history.json.calls',
        'stats': {
            'total_calls': len(rules_out),
            'frozen': n_frozen,
            'needs_review': n_needs,
            'v1_frozen': sum(1 for r in rules_out if r.get('v1_status') == 'frozen'),
            'v2_salvaged': sum(1 for r in rules_out if r.get('salvage_reason')),
        },
        'rules': rules_out,
        'settlements': old_settlements,
    }
    if old_settle_stats is not None:
        ledger['settle_stats'] = old_settle_stats
    json.dump(ledger, open(OUT, 'w', encoding='utf-8'), ensure_ascii=False, indent=2)
    print(f"[OK] 判据库已生成: {OUT}")
    print(f"  总 CALLS={len(rules_out)} | frozen={n_frozen} | needs_review={n_needs}")

if __name__ == '__main__':
    main()
