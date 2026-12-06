import { useEffect, useState } from 'react'
import { getExpressionCapabilities } from '../../../apis/reader'
import '../css/StrategySyntaxGuideModal.css'

type SyntaxGuideFunction = {
  name: string
  signature: string
  returns: string
  description: string
  example: string
}

type SyntaxGuideField = {
  name: string
  scope: string
  description: string
  example: string
}

type SyntaxGuideFieldSection = {
  title: string
  note: string
  fields: SyntaxGuideField[]
}

type SyntaxGuideDynamicFunction = {
  group: string
  functions: string
  signature: string
  meaning: string
}

const SYNTAX_GUIDE_CROSS_SECTION_FUNCTIONS: SyntaxGuideFunction[] = [
  { name: 'CS_MEAN / CS_SUM / CS_COUNT / CS_MIN / CS_MAX / CS_MEDIAN / CS_STD / CS_VAR', signature: 'CS_MEAN(x[, filter[, group]])，其余同形', returns: '每日共享值或组内各股值', description: '只用于市场／横截面指标。按同一天的股票统计，filter筛选、数值group分组；忽略无效x，STD/VAR使用样本口径。COUNT统计有效值数量。', example: 'MA(CS_MEAN(PCT_CHG, LISTED_DAYS>=60), 5)' },
  { name: 'CS_RANK / CS_ZSCORE', signature: 'CS_RANK(x[, filter[, group]])', returns: '每日各股值', description: '全市场或组内百分位排名／样本标准差标准化。RANK从小到大，平均并列名次除以样本数；不等同于时间窗口GRANK/LRANK。', example: 'CS_RANK(SUM(PCT_CHG,10), LISTED_DAYS>=60)' },
  { name: 'CS_GROUP_RANK', signature: 'CS_GROUP_RANK(group_value, filter, group)', returns: '每日各组成员值', description: '各组参与一次排名，返回平均并列名次除以有效组数。同组group_value应一致，可先用CS_MEAN或CS_MEDIAN计算；三个参数均必填。', example: 'G:=CS_MEAN(PCT_CHG,LISTED_DAYS>=60,CONCEPT_ID); CS_GROUP_RANK(G,LISTED_DAYS>=60,CONCEPT_ID)' },
  { name: 'CS_CORR / CS_SPEARMAN / CS_WMEAN', signature: 'CS_CORR(x,y[, filter[, group]])；CS_WMEAN(x,weight[, filter[, group]])', returns: '每日共享值或组内各股值', description: 'Pearson相关、平均并列秩相关、非负权重加权均值；数据成对有效才参与。', example: 'CS_SPEARMAN(PCT_CHG, AMOUNT/REF(MA(AMOUNT,20),1))' },
  { name: 'CS_QUANTILE / CS_TOPSHARE', signature: 'CS_QUANTILE(x,q[, filter[, group]])；CS_TOPSHARE(x,q[, filter[, group]])', returns: '每日共享值或组内各股值', description: 'q为[0,1]常数：线性插值分位数／最大ceil(q×样本数)项的合计占比。TOPSHARE要求非负x。', example: 'CS_TOPSHARE(AMOUNT,0.1,LISTED_DAYS>=60)' },
]

const SYNTAX_GUIDE_FUNCTIONS: SyntaxGuideFunction[] = [
  { name: 'MDD_RET', signature: 'MDD_RET(r, n)', returns: '最大回撤百分比', description: '输入日收益百分比和正整数常量窗口，沿复利路径计算最大回撤，包含窗口起点。窗口不足或含缺值时为空。', example: 'MDD_RET(PCT_CHG,20)；[-10,10]的两日最大回撤为10' },
  { name: 'LN / EXP / SQRT / ISVALID / NULL', signature: 'LN(x)、EXP(x)、SQRT(x)、ISVALID(x)、NULL()', returns: '数值', description: '自然对数、指数、平方根、有效值检测和显式空值；数学定义域错误或溢出为空。', example: 'IF(ISVALID(C), LN(C), NULL())' },
  { name: 'ABS', signature: 'ABS(x)', returns: '数值序列', description: '取绝对值。', example: '输入 [-2, 3] -> 输出 [2, 3]' },
  { name: 'MAX', signature: 'MAX(a, b)', returns: '数值序列', description: '逐项取较大值。', example: 'a=[1,5], b=[2,3] -> [2,5]' },
  { name: 'MIN', signature: 'MIN(a, b)', returns: '数值序列', description: '逐项取较小值。', example: 'a=[1,5], b=[2,3] -> [1,3]' },
  { name: 'DIV', signature: 'DIV(a, b)', returns: '数值序列', description: '安全除法，除数为 0 时返回 0。', example: 'a=[6,5], b=[2,0] -> [3,0]' },
  { name: 'COUNT', signature: 'COUNT(cond, n)', returns: '数值序列', description: '统计最近 n 根里条件成立的次数。', example: 'cond=[真,假,真,真], n=3 -> [1,1,2,2]' },
  { name: 'EXIST', signature: 'EXIST(cond, n)', returns: '布尔序列', description: '判断最近 n 根里条件是否至少成立过一次。', example: 'cond=[假,真,假,假], n=3 -> [假,真,真,真]' },
  { name: 'MA', signature: 'MA(x, n)', returns: '数值序列', description: '简单移动平均。', example: 'x=[1,2,3,4], n=3 -> [空,空,2,3]' },
  { name: 'REF', signature: 'REF(x, n)', returns: '数值序列', description: '取 n 根之前的值。', example: 'x=[10,11,12,13], n=2 -> [空,空,10,11]' },
  { name: 'LAST', signature: 'LAST(x, n)', returns: '标量(数字或布尔)', description: '取整段倒数第 n+1 根的值；仅用于允许末值查询的入口，普通评分与跟踪禁止使用，历史逐日取值用REF。', example: 'x=[10,11,12,13], n=0 -> 13；x=[假,真,真], n=1 -> 真' },
  { name: 'HHV', signature: 'HHV(x, n)', returns: '数值序列', description: '最近 n 根最高值。', example: 'x=[1,3,2,5], n=3 -> [空,空,3,5]' },
  { name: 'LLV', signature: 'LLV(x, n)', returns: '数值序列', description: '最近 n 根最低值。', example: 'x=[1,3,2,0], n=3 -> [空,空,1,0]' },
  { name: 'SUM', signature: 'SUM(x, n)', returns: '数值序列', description: '最近 n 根求和。', example: 'x=[1,2,3,4], n=3 -> [空,空,6,9]' },
  { name: 'STD', signature: 'STD(x, n)', returns: '数值序列', description: '最近 n 根标准差。', example: 'x=[1,3,3], n=2 -> [空,1,0]' },
  { name: 'IF', signature: 'IF(cond, a, b)', returns: '数值序列', description: '条件成立取 a，否则取 b。', example: 'cond=[真,假,真], a=[1,1,1], b=[0,0,0] -> [1,0,1]' },
  { name: 'CROSS', signature: 'CROSS(a, b)', returns: '布尔序列', description: 'a 当根上穿 b。', example: 'a=[1,2,4], b=[3,2,3] -> [假,假,真]' },
  { name: 'EMA', signature: 'EMA(x, n)', returns: '数值序列', description: '指数移动平均。', example: 'x=[1,2,3], n=3 -> [1,1.5,2.25]' },
  { name: 'SMA', signature: 'SMA(x, n, m)', returns: '数值序列', description: '平滑移动平均，权重约为 m / n。', example: 'x=[1,2,3], n=3, m=1 -> [1,1.33,1.89]' },
  { name: 'BARSLAST', signature: 'BARSLAST(cond)', returns: '数值序列', description: '距离上一次 cond 成立已经过去几根；首次命中前为空。', example: 'cond=[假,真,假,假,真] -> [空,0,1,2,0]' },
  { name: 'RSV', signature: 'RSV(C, H, L, n)', returns: '数值序列', description: '最近 n 根内先取最高价 HHV(H,n) 和最低价 LLV(L,n)，再按 (C-LLV)/(HHV-LLV)*100 逐根计算；分母为 0 时返回 0。', example: 'C=[8,9,10], H=[10,11,12], L=[6,7,8], n=3 -> [空,空,66.67]' },
  { name: 'GRANK', signature: 'GRANK(x, n)', returns: '数值序列', description: '最近 n 根里，当前值按从大到小的排名；1 表示最大。', example: 'x=[1,4,2], n=3 -> [空,空,2]' },
  { name: 'LRANK', signature: 'LRANK(x, n)', returns: '数值序列', description: '最近 n 根里，当前值按从小到大的排名；1 表示最小。', example: 'x=[3,2,1], n=3 -> [空,空,1]' },
  { name: 'GTOPCOUNT', signature: 'GTOPCOUNT(x, cond, win, topn)', returns: '数值序列', description: '最近 win 根按 x 从大到小取前 topn，统计其中 cond 成立的个数。', example: 'x=[1,5,3], cond=[真,假,真], win=3, topn=2 -> [空,空,1]' },
  { name: 'LTOPCOUNT', signature: 'LTOPCOUNT(x, cond, win, topn)', returns: '数值序列', description: '最近 win 根按 x 从小到大取前 topn，统计其中 cond 成立的个数。', example: 'x=[1,5,3], cond=[真,假,真], win=3, topn=2 -> [空,空,2]' },
  { name: 'GET', signature: 'GET(cond, x, n)', returns: '数值序列', description: '向前回看最近 n 根，取最后一次 cond 成立时对应的 x；不包含当前这根。', example: '可写 GET(CROSS(C, MA(C, 5)), C, 20) 取最近一次上穿时的收盘价' },
]

const SYNTAX_GUIDE_DYNAMIC_FUNCTIONS: SyntaxGuideDynamicFunction[] = [
  { group: '动态计数 / 引用', functions: 'COUNTD / EXISTD / REFD', signature: 'COUNTD(cond, win, max_win)；EXISTD(cond, win, max_win)；REFD(x, offset, max_offset)', meaning: 'win/offset 可以是数值序列，例如 GAP；第三个参数是正整数上限，也用于 warmup。' },
  { group: '动态窗口统计', functions: 'HHVD / LLVD / MAD / SUMD / STDD', signature: '函数名(x, win, max_win)', meaning: '每根 K 线用当根 win 回看，分别计算最高、最低、均值、求和、标准差；max_win 必须是正整数。' },
  { group: '动态排名 / 取值', functions: 'GRANKD / LRANKD / GETD', signature: 'GRANKD(x, win, max_win)；GETD(cond, x, win, max_win)', meaning: '排名函数按动态 win 排序；GETD 在动态 win 内找最近一次条件成立对应的 x；max_win 必须是正整数。' },
  { group: '动态扩展指标', functions: 'RSVD / GTOPCOUNTD / LTOPCOUNTD', signature: 'RSVD(C,H,L,win,max_win)；GTOPCOUNTD(x,cond,win,topn,max_win)', meaning: 'RSVD 是动态窗口 RSV；TOPCOUNTD 在动态 win 内排序后取前 topn 统计条件次数；max_win 必须是正整数。' },
]

function SyntaxFunctionTable({ items }: { items: SyntaxGuideFunction[] }) {
  return (
    <div className="strategy-syntax-guide-table-wrap">
      <table className="strategy-syntax-guide-table strategy-syntax-guide-function-table">
        <thead>
          <tr>
            <th>函数</th>
            <th>签名</th>
            <th className="strategy-syntax-guide-return">返回</th>
            <th>作用</th>
            <th>输入输出例子</th>
          </tr>
        </thead>
        <tbody>
          {items.map((item) => (
            <tr key={item.name}>
              <td><code>{item.name}</code></td>
              <td><code>{item.signature}</code></td>
              <td className="strategy-syntax-guide-return">{item.returns}</td>
              <td>{item.description}</td>
              <td>{item.example}</td>
            </tr>
          ))}
        </tbody>
      </table>
    </div>
  )
}

const SYNTAX_GUIDE_FIELD_SECTIONS: SyntaxGuideFieldSection[] = [
  {
    title: '5. 常用行情字段',
    note: '这些字段来自历史 K 线或实时拼接后的 K 线序列，大部分表达式都可以直接使用。资金流向只保留成交量口径；对应交易日没有数据或实时交易日尚未下载资金流向时按空值处理。',
    fields: [
      { name: 'C / O / H / L / V', scope: '通用', description: '收盘 / 开盘 / 最高 / 最低 / 成交量。', example: 'C > O AND V > MA(V, 5)' },
      { name: 'AMOUNT', scope: '通用', description: '成交额。', example: 'AMOUNT > MA(AMOUNT, 10)' },
      { name: 'PRE_CLOSE', scope: '通用', description: '昨收价。', example: 'C > PRE_CLOSE' },
      { name: 'CHANGE / PCT_CHG', scope: '通用', description: '涨跌额 / 涨跌幅；其中 PCT_CHG 的单位是百分比。', example: 'PCT_CHG >= 5' },
      { name: 'TOR', scope: '通用', description: '换手率。', example: 'TOR > 8' },
      { name: 'B_SM_V / S_SM_V', scope: '通用', description: '小单买入量 / 卖出量。', example: 'B_SM_V > S_SM_V' },
      { name: 'B_MD_V / S_MD_V', scope: '通用', description: '中单买入量 / 卖出量。', example: 'B_MD_V > MA(B_MD_V, 5)' },
      { name: 'B_LG_V / S_LG_V', scope: '通用', description: '大单买入量 / 卖出量。', example: 'B_LG_V > S_LG_V' },
      { name: 'B_ELG_V / S_ELG_V', scope: '通用', description: '特大单买入量 / 卖出量。', example: 'B_ELG_V > MA(B_ELG_V, 5)' },
      { name: 'NET_MF_V', scope: '通用', description: '净流入量。', example: 'NET_MF_V > 0' },
    ],
  },
  {
    title: '6. 额外运行时字段',
    note: '这些字段由后端运行时统一注入，后续新增基础字段也会沿用这套入口。',
    fields: [
      { name: 'ZHANG', scope: '通用', description: '涨停幅比例，例如普通股约 0.095、创业板/科创板约 0.195、北交所约 0.295、ST 约 0.045。', example: 'PCT_CHG >= ZHANG * 100' },
      { name: 'TOTAL_MV_YI', scope: '通用', description: '推测流通市值，单位“亿”；AMOUNT（千元） ÷ TOR（%） ÷ 1000，按成交均价计价。成交额或换手率缺失、非正时为空。', example: 'TOTAL_MV_YI <= 300' },
      { name: 'S_RANK', scope: '通用', description: '走势相似榜排名；按已计算并保存的交易日逐日注入，未计算日期为空值。', example: 'S_RANK <= 100' },
      { name: '自定义市场／横截面指标', scope: '通用', description: '在指标管理选择市场或横截面范围，使用CS_MEAN、CS_RANK、CS_SPEARMAN等跨股票函数，补算后按用户定义名称直接引用。市场同日共享，横截面同日各股不同；实时未保存日期为空。', example: 'MY_MARKET > 0 AND MY_RANK > 0.8' },
      { name: 'I / ISZ / I300', scope: '通用', description: '上证指数 / 深证成指 / 沪深300 的日涨幅，单位是百分比。', example: 'PCT_CHG > I300 + 2' },
      { name: 'I500 / ICY / I50 / I1000', scope: '通用', description: '中证500 / 创业板指 / 上证50 / 中证1000 的日涨幅，单位是百分比。', example: 'I1000 > I50' },
      { name: '指数字段_指标列名', scope: '通用', description: '读取对应指数在 stock_data 中的原始数值，按交易日与股票对齐；支持 O、H、L、C、V 等行情别名及自定义指标列。指数没有该日数据时为空值。', example: 'I_PCT_CHG > 1 AND I300_C > I300_MA5' },
    ],
  },
  {
    title: '7. 新筹码库字段',
    note: '这些字段来自 cyq_chen.db 的 cyq_chen_snapshot，会按股票代码和交易日对齐注入；排名计算、表达式选股、统计验证、模拟盘和实时监控都可使用。库、表、列或日期缺失时按空值处理。',
    fields: [
      { name: 'CYQ_TRAP_COEF', scope: '通用', description: '逐批汇总：筹码份额×正的(成本价/现价−1)×连续套牢日数/120，时间120日封顶；表示按时间加权的浮亏占当前流通市值比例，可超过1。解套归零，覆盖不足时为空。版本2需重建历史，旧阈值不适用。', example: 'CYQ_TRAP_COEF > 0.2' },
      { name: 'CYQ_REAL_LOSS20', scope: '通用', description: '20个交易日的有界模拟实现亏损日均：卖出份额×正的(成本−成交代表价)/(成本＋成交代表价)。不是账户亏损或累计亏损百分比；不足20日为空。', example: 'CYQ_REAL_LOSS20 < 0.005' },
      { name: 'CYQ_MAIN_AGE_NEW5', scope: '通用', description: '主力收盘0—4报价日新筹码占自身库存的百分点；V5始终维护主散年龄账本；旧历史、空身份或观察不足时为空。', example: 'CYQ_MAIN_AGE_NEW5 > 20' },
      { name: 'CYQ_MAIN_AGE_KNOWN_GE20', scope: '通用', description: '主力收盘已知20报价日以上筹码占自身库存的百分点；V5始终维护主散年龄账本；旧历史、空身份或观察不足时为空。', example: 'CYQ_MAIN_AGE_KNOWN_GE20 > 20' },
      { name: 'CYQ_MAIN_AGE_INITIAL', scope: '通用', description: '主力收盘初始年龄未知筹码占自身库存的百分点；V5始终维护主散年龄账本；旧历史、空身份或观察不足时为空。', example: 'CYQ_MAIN_AGE_INITIAL > 20' },
      { name: 'CYQ_RETAIL_AGE_NEW5', scope: '通用', description: '散户收盘0—4报价日新筹码占自身库存的百分点；V5始终维护主散年龄账本；旧历史、空身份或观察不足时为空。', example: 'CYQ_RETAIL_AGE_NEW5 > 20' },
      { name: 'CYQ_RETAIL_AGE_KNOWN_GE20', scope: '通用', description: '散户收盘已知20报价日以上筹码占自身库存的百分点；V5始终维护主散年龄账本；旧历史、空身份或观察不足时为空。', example: 'CYQ_RETAIL_AGE_KNOWN_GE20 > 20' },
      { name: 'CYQ_RETAIL_AGE_INITIAL', scope: '通用', description: '散户收盘初始年龄未知筹码占自身库存的百分点；V5始终维护主散年龄账本；旧历史、空身份或观察不足时为空。', example: 'CYQ_RETAIL_AGE_INITIAL > 20' },
      { name: 'CYQ_MAIN_BOUGHT', scope: '通用', description: '模型当日实际结算流量main_bought，单位为每100份总库存；由换手分配形成，不是实际账户成交，旧历史未补算为空。', example: 'CYQ_MAIN_BOUGHT > 0' },
      { name: 'CYQ_MAIN_SOLD', scope: '通用', description: '模型当日实际结算流量main_sold，单位为每100份总库存；由换手分配形成，不是实际账户成交，旧历史未补算为空。', example: 'CYQ_MAIN_SOLD > 0' },
      { name: 'CYQ_RETAIL_BOUGHT', scope: '通用', description: '模型当日实际结算流量retail_bought，单位为每100份总库存；由换手分配形成，不是实际账户成交，旧历史未补算为空。', example: 'CYQ_RETAIL_BOUGHT > 0' },
      { name: 'CYQ_RETAIL_SOLD', scope: '通用', description: '模型当日实际结算流量retail_sold，单位为每100份总库存；由换手分配形成，不是实际账户成交，旧历史未补算为空。', example: 'CYQ_RETAIL_SOLD > 0' },
      { name: 'CYQ_RULE_SOLD', scope: '通用', description: 'V5规则分配的当日卖出量，每100份总库存计量。', example: 'CYQ_RULE_SOLD > 0' },
      { name: 'CYQ_FALLBACK_SOLD', scope: '通用', description: 'V5兜底补足的当日卖出量，每100份总库存计量。', example: 'CYQ_FALLBACK_SOLD > 0' },
      { name: 'CYQ_AGE_NEW5', scope: '通用', description: '混合年龄中0—4报价日成交筹码占全部库存的百分点（0—100）；至少5次观察，旧历史未补算时为空。', example: 'CYQ_AGE_NEW5 < 30' },
      { name: 'CYQ_AGE_KNOWN_GE20', scope: '通用', description: '已知成交来源20+报价日占全部库存的百分点，不含初始未知；至少21次观察。', example: 'CYQ_AGE_KNOWN_GE20 > 40' },
      { name: 'CYQ_AGE_INITIAL', scope: '通用', description: '混合年龄账本中初始年龄未知库存的百分点（0—100），不是主散初始来源或基础K/U。', example: 'CYQ_AGE_INITIAL < 10' },
      { name: 'CYQ_TPR / CYQ_TTR', scope: '通用', description: '新筹码整体获利 / 套牢筹码比例。', example: 'CYQ_TPR > 0.6 AND CYQ_TTR < 0.35' },
      { name: 'CYQ_MPR / CYQ_MTR', scope: '通用', description: '新筹码主力获利 / 套牢筹码比例。', example: 'CYQ_MPR > 0.6 AND CYQ_MTR < 0.35' },
      { name: 'CYQ_MAC', scope: '通用', description: '主力成本桶加权均价。筹码生成中注入滞后一个有效报价的连续序列，支持REF/MA/COUNT和断点续算；评分和图表读取当日收盘值。', example: 'C > CYQ_MAC' },
      { name: 'CYQ_PEAK', scope: '通用', description: '新筹码总筹码峰值价格。', example: 'C > CYQ_PEAK' },
      { name: 'CYQ_MT / CYQ_RT', scope: '通用', description: '每日收盘主力 / 散户持仓百分点，总筹码归一化为100；CYQ_MT=65表示主力持仓65%。详情图绘图表达式可引用。', example: 'MA(CYQ_MT, 5)' },
      { name: 'CYQ_MIN / CYQ_MAX', scope: '通用', description: '新筹码分布的最低 / 最高价格边界。', example: 'C >= CYQ_MIN AND C <= CYQ_MAX' },
      { name: 'CYQ_P70L / CYQ_P70H / CYQ_P70C', scope: '通用', description: '70% 筹码集中区下沿 / 上沿 / 集中度。', example: 'CYQ_P70C > 0.4' },
      { name: 'CYQ_P90L / CYQ_P90H / CYQ_P90C', scope: '通用', description: '90% 筹码集中区下沿 / 上沿 / 集中度。', example: 'C > CYQ_P90H' },
    ],
  },
  {
    title: '8. 筹码变动策略附加字段',
    note: '这些字段只在 chip_change_rule.toml 的筹码变动策略中可用。字段读取当日交易前状态。卖方RATE相对当前成本桶中点，买方RATE相对上一有效报价收盘（首报价以今开为参照）；单位是百分比，30表示30%。旧MAIN_AGE_*、RETAIL_AGE_*及BUCKET年龄结构输入已移除，卖方用AGE选择批次。',
    fields: [
      { name: 'RATEO', scope: '筹码变动策略', description: '当日开盘价相对参照价的涨跌幅，单位%；卖方参照当前成本桶中点，买方参照前收，首报价参照今开。', example: 'RATEO > 30' },
      { name: 'RATEH', scope: '筹码变动策略', description: '当日最高价相对参照价的涨跌幅，单位%；卖方参照当前成本桶中点，买方参照前收，首报价参照今开。', example: 'RATEH > 30' },
      { name: 'RATEL', scope: '筹码变动策略', description: '当日最低价相对参照价的涨跌幅，单位%；卖方参照当前成本桶中点，买方参照前收，首报价参照今开。', example: 'RATEL < -8' },
      { name: 'RATEC', scope: '筹码变动策略', description: '当日收盘价相对参照价的涨跌幅，单位%；卖方参照当前成本桶中点，买方参照前收，首报价参照今开。', example: 'RATEC > 10' },
      { name: 'MAIN_CHIP_RATIO', scope: '筹码变动策略', description: '交易前主力占比，取值0—1；买方读全分布占比，卖方读当前成本桶占比。', example: 'MAIN_CHIP_RATIO > 0.6' },
      { name: 'MAIN_CHIP_TOTAL / RETAIL_CHIP_TOTAL', scope: '筹码变动策略', description: '当前全分布主力 / 散户筹码量，按比例归一化后两者相加约等于 100。', example: 'MAIN_CHIP_TOTAL > RETAIL_CHIP_TOTAL' },
      { name: 'AGE', scope: '筹码变动卖方策略', description: '当前批次的报价年龄，买入当天为0，下次有效报价为1；初始年龄未知。仅影响满足条件的年龄批次，可与成本条件组合，不支持REF、MA等时序包装。', example: 'AGE >= 3 AND RATEC > 0' },
    ],
  },
  {
    title: '9. 指标列自动注入',
    note: 'DataReader 会把 stock_data 里实际存在的数值列自动转成大写变量；这通常是行情基础列之外的指标列，不等于 stock_list.csv 里的市值字段都会天然出现在这里。',
    fields: [
      { name: '已落库指标列 / 自定义数值列', scope: '按数据源实际情况', description: '已落库逐股指标和配置中的市场／横截面指标都可按名称引用；配置变更或修复待补算时为空。', example: 'MY_IND > MA(MY_IND, 5)' },
    ],
  },
  {
    title: '10. 实时监控模板附加字段',
    note: '下面这些字段只在“实时监控”页面的模板表达式中可用，策略打分、选股或统计表达式里不要直接写。',
    fields: [
      { name: 'RANK', scope: '实时监控', description: '按当前榜单模式注入的历史排名序列；总榜读取 score_summary.rank，场景榜读取 scene_details.scene_rank；runtime 最新一根固定留空。', example: 'RANK <= 100 AND RT_OP >= 2' },
    ],
  },
  {
    title: '11. 表达式选股 / 模拟盘附加字段',
    note: 'RANK 在表达式选股与模拟盘买点方程中按交易日对齐；模拟盘卖点方程额外注入持仓相关字段。',
    fields: [
      { name: 'RANK', scope: '表达式选股 / 模拟盘买点', description: '个股在 score_summary 中按交易日对齐后的排名序列；1 表示当日排名第一。', example: 'RANK <= 100 AND C > MA(C, 20)' },
      { name: 'TIME', scope: '模拟盘卖点', description: '买入后经过的交易日数，买入当日为 0。', example: 'TIME >= 5' },
      { name: 'RATEO', scope: '模拟盘卖点', description: '当日开盘价相对买入成本的收益率，单位是百分比。', example: 'RATEO <= -3' },
      { name: 'RATEH', scope: '模拟盘卖点', description: '当日最高价相对买入成本的收益率，单位是百分比。', example: 'RATEH >= 8' },
    ],
  },
]

type StrategySyntaxGuideModalProps = {
  open: boolean
  onClose: () => void
}

export default function StrategySyntaxGuideModal({
  open,
  onClose,
}: StrategySyntaxGuideModalProps) {
  const [intradayRealtimeFields, setIntradayRealtimeFields] = useState<SyntaxGuideField[]>([])

  useEffect(() => {
    if (!open) return
    let active = true
    void getExpressionCapabilities()
      .then((capabilities) => {
        if (!active) return
        setIntradayRealtimeFields(capabilities.intradayRealtimeFields.map((field) => ({
          ...field,
          scope: '实时监控',
        })))
      })
      .catch(() => {
        if (active) setIntradayRealtimeFields([])
      })
    return () => {
      active = false
    }
  }, [open])

  useEffect(() => {
    if (!open) {
      return
    }
    function onKeyDown(event: KeyboardEvent) {
      if (event.key === 'Escape') {
        onClose()
      }
    }
    window.addEventListener('keydown', onKeyDown)
    return () => window.removeEventListener('keydown', onKeyDown)
  }, [onClose, open])

  if (!open) {
    return null
  }

  const fieldSections = SYNTAX_GUIDE_FIELD_SECTIONS.map((section) => (
    section.title === '10. 实时监控模板附加字段'
      ? { ...section, fields: [...intradayRealtimeFields, ...section.fields] }
      : section
  ))

  return (
    <div
      className="strategy-syntax-guide-backdrop"
      role="presentation"
      onClick={(event) => {
        if (event.target === event.currentTarget) {
          onClose()
        }
      }}
    >
      <div className="strategy-syntax-guide-modal" role="dialog" aria-modal="true">
        <div className="strategy-syntax-guide-head">
          <div>
            <h3>策略语法说明书</h3>
            <p>
              表达式支持多句，最后一句作为最终结果；常见字段可直接写 <code>C / O / H / L / V</code>。
            </p>
          </div>
          <button type="button" className="settings-secondary-btn" onClick={onClose}>
            关闭
          </button>
        </div>

        <section className="strategy-syntax-guide-section">
          <h4>1. 赋值</h4>
          <p>用 <code>:=</code> 给中间变量命名，用 <code>;</code> 分隔多句。</p>
          <pre className="strategy-syntax-guide-code">{`N := 20;
BASE := MA(C, N);
VOL_OK := V > MA(V, 5);
C > BASE AND VOL_OK`}</pre>
        </section>

        <section className="strategy-syntax-guide-section">
          <h4>2. 表达式</h4>
          <div className="strategy-syntax-guide-chip-list">
            <span>算术：+ - * /</span>
            <span>比较：&gt; &gt;= &lt; &lt;= == != IN</span>
            <span>逻辑：AND OR NOT</span>
            <span>分组：(...)</span>
          </div>
          <pre className="strategy-syntax-guide-code">{`C > O AND V > MA(V, 5)
C IN [MA(C, 5), HHV(C, 20))
NOT(CROSS(C, MA(C, 10)))
IF(C > O, C - O, 0)`}</pre>
        </section>

        <section className="strategy-syntax-guide-section">
          <h4>3. 返回结果</h4>
          <p>普通评分V2的 score 必须输出数值：条件用 IF 转为分数，窗口和限幅写在公式内。布尔表达式仍用于选股、筹码条件和跟踪条件。</p>
          <div className="strategy-syntax-guide-result-grid">
            <div>
              <span>布尔序列例子</span>
              <strong>C &gt; MA(C, 20)</strong>
            </div>
            <div>
              <span>数值序列例子</span>
              <strong>COUNT(C &gt; O, 5)</strong>
            </div>
          </div>
        </section>

        <section className="strategy-syntax-guide-section">
          <h4>4. 支持的函数</h4>
          <SyntaxFunctionTable items={SYNTAX_GUIDE_FUNCTIONS} />
          <div className="strategy-syntax-guide-subsection">
            <h5>市场 / 横截面函数</h5>
            <p>这些函数只用于指标管理中的市场或横截面范围，按同一天股票集合计算，不参与普通逐股时间序列。</p>
            <SyntaxFunctionTable items={SYNTAX_GUIDE_CROSS_SECTION_FUNCTIONS} />
          </div>
          <div className="strategy-syntax-guide-subsection">
            <h5>动态窗口 D 函数</h5>
            <p>
              D 函数用于“窗口/偏移本身也是序列”的场景，例如 <code>GAP := REF(BARSLAST(RED0), 1)</code> 后按每根 K 线自己的 GAP 回看。
              写法会比普通函数多一个正整数上限参数，运行时会把动态窗口截到该上限，查询 warmup 也按这个上限准备历史数据。
            </p>
            <div className="strategy-syntax-guide-table-wrap">
              <table className="strategy-syntax-guide-table">
                <thead>
                  <tr>
                    <th>类型</th>
                    <th>函数</th>
                    <th>新写法</th>
                    <th>含义</th>
                  </tr>
                </thead>
                <tbody>
                  {SYNTAX_GUIDE_DYNAMIC_FUNCTIONS.map((item) => (
                    <tr key={item.group}>
                      <td>{item.group}</td>
                      <td><code>{item.functions}</code></td>
                      <td><code>{item.signature}</code></td>
                      <td>{item.meaning}</td>
                    </tr>
                  ))}
                </tbody>
              </table>
            </div>
            <pre className="strategy-syntax-guide-code">{`GAP := REF(BARSLAST(RED0), 1);
MID_OK := GAP > 4 AND COUNTD(REF(MID_STRONG, 1), GAP, 60) <= 1;
PRE_H := REFD(H, GAP + 1, 60);`}</pre>
          </div>
        </section>

        {fieldSections.map((section) => {
          const omitScope = section.title.startsWith('8.') || section.title.startsWith('10.')
          return (
            <section key={section.title} className="strategy-syntax-guide-section">
              <h4>{section.title}</h4>
              <p>{section.note}</p>
              <div className="strategy-syntax-guide-table-wrap">
                <table className={`strategy-syntax-guide-table strategy-syntax-guide-field-table${omitScope ? ' is-without-scope' : ''}`}>
                  <thead>
                    <tr>
                      <th>字段</th>
                      {omitScope ? null : <th className="strategy-syntax-guide-scope">范围</th>}
                      <th>作用</th>
                      <th>例子</th>
                    </tr>
                  </thead>
                  <tbody>
                    {section.fields.map((item) => (
                      <tr key={`${section.title}-${item.name}`}>
                        <td><code>{item.name}</code></td>
                        {omitScope ? null : <td className="strategy-syntax-guide-scope">{item.scope}</td>}
                        <td>{item.description}</td>
                        <td>{item.example}</td>
                      </tr>
                    ))}
                  </tbody>
                </table>
              </div>
            </section>
          )
        })}
      </div>
    </div>
  )
}
