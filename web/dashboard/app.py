"""Local snapshot dashboard. Run: python -m streamlit run dashboard/app.py."""
import sys
from pathlib import Path
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
from plotly.subplots import make_subplots
import streamlit as st
from dashboard.sessions import day_breaks, lunch_break, compact_dates
from dashboard.data import active, load_snapshot, fingerprint, compare, intraday

st.set_page_config(page_title='Market Atlas | Vietnam', page_icon='◈', layout='wide')
st.markdown('<style>' + Path(__file__).with_name('theme.css').read_text(encoding='utf-8') + '</style>', unsafe_allow_html=True)
px.defaults.color_discrete_sequence = ['#38bdf8', '#a78bfa', '#4ade80', '#fbbf24']

@st.cache_data(max_entries=2, show_spinner='Đang kiểm tra và chuẩn bị snapshot…')
def cached_snapshot(signature):
    return load_snapshot(signature[0])

@st.cache_data(show_spinner=False, max_entries=40)
def cached_intraday(signature, symbol, kind, day):
    return intraday(symbol, kind, day, signature[0])


@st.cache_data(max_entries=2, show_spinner=False)
def load_coverage(signature, snapshot_id):
    path = signature[0] / 'symbol_daily_coverage.parquet'
    if not path.exists():
        return None
    frame = pd.read_parquet(path)
    if not frame.gold_snapshot_id.eq(str(snapshot_id)).all():
        raise ValueError('Bảng độ phủ khác phiên bản Gold.')
    return frame


def chart(fig, height=350, intraday_breaks=None):
    if fig.data and fig.data[0].type in ('scatter','bar','candlestick'):
        breaks = daily_breaks if intraday_breaks is None else intraday_breaks
        fig.update_xaxes(type='date', rangebreaks=breaks)

    fig.update_layout(template='plotly_dark', paper_bgcolor='#0e1223', plot_bgcolor='#0e1223',
                      height=height, margin=dict(l=12,r=12,t=38,b=20),
                      font=dict(family='Segoe UI, Arial',color='#e2e8f0',size=13),
                      colorway=['#50d7bc','#818cf8','#f7bd60','#fb7185'],
                      legend=dict(orientation='h',y=-.22,title_text=''), hovermode='x unified')
    fig.update_xaxes(showgrid=False)
    fig.update_yaxes(gridcolor='#223047')
    st.plotly_chart(fig, width='stretch', theme=None, config={'displaylogo':False})


def fmt(value, digits=2):
    return 'N/A' if pd.isna(value) else f'{value:,.{digits}f}'


def candle(frame, time='trade_date', ma=True):
    fig=make_subplots(rows=2,cols=1,shared_xaxes=True,vertical_spacing=.04,row_heights=[.75,.25])
    fig.add_trace(go.Candlestick(x=frame[time],open=frame.open,high=frame.high,low=frame.low,close=frame.close,
        name='OHLC',increasing_line_color='#50d7bc',decreasing_line_color='#fb7185'),row=1,col=1)
    if ma:
        fig.add_trace(go.Scatter(x=frame[time],y=frame.ma20,name='MA20',line=dict(color='#f7bd60',width=1.5),connectgaps=False),row=1,col=1)
    fig.add_trace(go.Bar(x=frame[time],y=frame.volume,name='Khối lượng',marker_color=['#50d7bc' if c>=o else '#fb7185' for c,o in zip(frame.close,frame.open)]),row=2,col=1)
    fig.update_layout(xaxis_rangeslider_visible=False)
    chart(fig,550, None if ma else lunch_break(frame[time]) if compress else [])

try:
    root = active()
    signature = (root, fingerprint(root))
    meta,daily,dim,calendar=cached_snapshot(signature)
    quality = load_coverage(signature, meta['snapshot_id'])
except (OSError,ValueError,KeyError) as exc:
    st.error(f'Không đọc được snapshot: {exc}')
    st.info('Giải nén dashboard-handoff.zip vào gốc dự án; cần đủ data/dashboard/.')
    st.stop()

st.sidebar.markdown('<div class="brand"><span class="brand-mark" aria-hidden="true">M</span><span>MARKET ATLAS</span></div>', unsafe_allow_html=True)
st.sidebar.caption('NGHIÊN CỨU THỊ TRƯỜNG VIỆT NAM')
page=st.sidebar.radio('Không gian phân tích',['Tổng quan','Chi tiết mã','So sánh','Độ phủ dữ liệu'],key='page')
start,end= daily.trade_date.min(), daily.trade_date.max()
period=st.sidebar.date_input('Khoảng phân tích',(start,end),min_value=start,max_value=end)
if len(period)!=2:
    st.info('Chọn đủ ngày bắt đầu và kết thúc.'); st.stop()
a,b=period
compress = st.sidebar.toggle('Ẩn ngày nghỉ và giờ nghỉ trưa', value=True)
closed = day_breaks(zip(calendar.trade_date, calendar.schedule_status), set(daily.trade_date))
daily_breaks = [dict(values=[d.isoformat() for d in closed])] if compress and closed else []
if compress:
    st.sidebar.caption('Khoảng trống chưa xác định vẫn được giữ trên biểu đồ.')
exchanges=st.sidebar.multiselect('Sàn cổ phiếu',sorted(daily.loc[daily.market_type.eq('STOCK'),'exchange_name'].unique()),default=['HOSE','HNX','UPCoM'])
st.sidebar.divider()
st.sidebar.caption(f'SNAPSHOT • {meta["last_trade_date"]}\n\nDữ liệu lịch sử, không phải bảng giá trực tiếp.')
st.sidebar.caption('Giá cổ phiếu: nghìn VND. Giá chưa điều chỉnh sự kiện doanh nghiệp. Phân ngành tham khảo 2025; sàn theo danh mục snapshot.')
descriptions = {'Tổng quan':'Chỉ số, độ rộng và thanh khoản trong một góc nhìn.', 'Chi tiết mã':'Từ xu hướng ngày đến từng nến phút của phiên.', 'So sánh':'Cùng mốc thời gian. So sánh hiệu suất và tương quan.', 'Độ phủ dữ liệu':'Kiểm tra nguồn gốc, độ phủ và khoảng trống dữ liệu.'}
st.markdown(f'<div class="hero"><div class="eyebrow">WORKSPACE / VIETNAM EQUITIES</div><h1>{page}</h1><p class="muted">{descriptions[page]}</p><span class="snapshot-badge">SNAPSHOT LỊCH SỬ · {end:%d/%m/%Y}</span></div>',unsafe_allow_html=True)
st.caption(f'Dữ liệu đến {end:%d/%m/%Y}  ·  Xuất {pd.Timestamp(meta["exported_at_utc"]).tz_convert("Asia/Ho_Chi_Minh"):%d/%m/%Y %H:%M} (VN)  ·  Snapshot {meta["snapshot_id"]}')
window=daily[daily.trade_date.between(a,b)]
market_gaps = sorted(set(calendar.loc[calendar.trade_date.between(a,b) &
    calendar.schedule_status.eq('expected_weekday'),'trade_date']) - set(window.trade_date))
if market_gaps:
    st.warning(f'{len(market_gaps)} ngày trong tuần chưa có dữ liệu toàn thị trường. ' + compact_dates(market_gaps))
if quality is not None:
    quality = quality[quality.trade_date.between(a,b)]
stocks=window[window.market_type.eq('STOCK') & window.exchange_name.isin(exchanges)]

if page=='Tổng quan':
    days=sorted(window.trade_date.unique())
    if not days: st.info('Khoảng này không có dữ liệu.'); st.stop()
    day=st.selectbox('Phiên quan sát',options=days,index=len(days)-1,format_func=lambda d:d.strftime('%d/%m/%Y'))
    current=stocks[stocks.trade_date.eq(day)]
    cols=st.columns(4)
    for i,s in enumerate(['VNINDEX','VN30']):
        r=window[window.symbol.eq(s)&window.trade_date.eq(day)]
        if r.empty: cols[i].metric(s,'N/A')
        else:
            r=r.iloc[0]; cols[i].metric(s,fmt(r.close),f'{fmt(r.change)} điểm · {fmt(r.change_pct)}%')
    cols[2].metric('Khối lượng cổ phiếu',fmt(current.volume.sum()/1e6,1)+' triệu')
    cols[3].metric('Mã có dữ liệu phiên',f'{len(current):,}')
    ref=daily.loc[daily.trade_date.eq(day),'reference_date'].iloc[0]
    st.caption(f'Phiên tham chiếu chung: {ref if pd.notna(ref) else "Chưa có"}. Chỉ số không chịu bộ lọc sàn; tổng khối lượng chỉ gồm cổ phiếu.')
    left,right=st.columns([1.35,1])
    with left:
        st.header('Diễn biến chỉ số')
        chart(px.line(window[window.market_type.eq('INDEX')],x='trade_date',y='close',color='symbol',labels={'close':'Điểm','trade_date':'Ngày'}))
    with right:
        st.header('Độ rộng thị trường')
        breadth=stocks.assign(direction=stocks.change_pct.map(lambda x:'Thiếu tham chiếu' if pd.isna(x) else 'Tăng' if x>0 else 'Giảm' if x<0 else 'Đứng giá'))
        counts=breadth.groupby(['trade_date','direction']).size().reset_index(name='Số mã')
        chart(px.bar(counts,x='trade_date',y='Số mã',color='direction',color_discrete_map={'Tăng':'#50d7bc','Giảm':'#fb7185','Đứng giá':'#f7bd60','Thiếu tham chiếu':'#64748b'}))
    st.header('Dòng tiền theo ngành · ước tính')
    st.caption(f'Có nhãn ngành: {current.sector_name.ne("Chưa có ngành").sum()}/{len(current)} mã trong phiên/bộ lọc. Diện tích = tổng close phút × volume phút × 1.000; không phải vốn hóa.')
    sectors=current.groupby('sector_name',as_index=False).agg(value=('estimated_traded_value_vnd','sum'),change=('change_pct','mean'))
    sectors=sectors[sectors.value.gt(0)]
    if not sectors.empty:
        chart(px.treemap(sectors,path=['sector_name'],values='value',color='change',color_continuous_scale=['#fb7185','#24334b','#50d7bc'],color_continuous_midpoint=0,labels={'change':'Biến động trung bình (%)','value':'GTGD ước tính (VND)'}))
    st.caption('Màu ngành: trung bình đơn giản biến động các mã có tham chiếu, không phải chỉ số ngành có trọng số.')
    st.header('Bảng xếp hạng phiên')
    ranking=st.radio('Xếp hạng',['Tăng mạnh','Giảm mạnh','Khối lượng'],horizontal=True)
    ranked=current if ranking=='Khối lượng' else current[current.change_pct.gt(0) if ranking=='Tăng mạnh' else current.change_pct.lt(0)]
    ranked=ranked.sort_values('volume' if ranking=='Khối lượng' else 'change_pct',ascending=ranking=='Giảm mạnh').head(10)
    if ranked.empty: st.info('Không có mã phù hợp với bộ lọc và nhóm xếp hạng này.')
    event=st.dataframe(ranked[['symbol','company_name','exchange_name','close','change_pct','volume']],hide_index=True,width='stretch',column_config={'symbol':'Mã','company_name':'Doanh nghiệp','exchange_name':'Sàn','close':st.column_config.NumberColumn('Đóng cửa',format='%.2f'),'change_pct':st.column_config.NumberColumn('Biến động (%)',format='%.2f'),'volume':st.column_config.NumberColumn('Khối lượng',format='localized')},on_select='rerun',selection_mode='single-row')
    if event.selection.rows:
        st.session_state['detail_symbol']=ranked.iloc[event.selection.rows[0]].symbol
        st.info('Đã chọn mã. Mở “Chi tiết mã” ở thanh bên để phân tích.')
    chart(px.bar(stocks.groupby('trade_date',as_index=False).volume.sum(),x='trade_date',y='volume',labels={'volume':'Khối lượng cổ phiếu','trade_date':'Ngày'}),260)

elif page=='Chi tiết mã':
    all_symbols=sorted(daily.symbol.unique())
    names=dim.set_index('symbol').company_name.to_dict()
    chosen=st.session_state.get('detail_symbol','ACB')
    symbol=st.selectbox('Tìm mã hoặc công ty',all_symbols,index=all_symbols.index(chosen) if chosen in all_symbols else 0,format_func=lambda s:f'{s} · {names.get(s,"Chỉ số")}',key='symbol_choice')
    st.caption('Chi tiết mã độc lập với bộ lọc sàn; khoảng ngày vẫn áp dụng.')
    history=daily[daily.symbol.eq(symbol)]
    data=history[history.trade_date.between(a,b)]
    if quality is not None:
        checks = quality[quality.symbol.eq(symbol)]
        absent = checks.loc[checks.data_status.eq('NEEDS_REVIEW'),'trade_date'].tolist()
        exchange_gaps = checks.loc[checks.data_status.eq('MISSING_EXCHANGE'),'trade_date'].tolist()
        if exchange_gaps:
            st.warning('Sàn không có nến cổ phiếu trong các ngày ' + compact_dates(exchange_gaps))
        if absent:
            st.info(f'{symbol} không có nến trong {len(absent)} phiên có dữ liệu trên sàn. '
                    'Cần kiểm tra nguồn và tình trạng giao dịch trước khi kết luận mất dữ liệu.')
            with st.expander('Xem ngày thiếu riêng của mã'):
                st.write(compact_dates(absent))
        if checks.data_status.eq('OUTSIDE_LISTING').any():
            st.caption('Khoảng chọn có ngày nằm ngoài thời gian niêm yết của mã.')
    else:
        st.caption('Bản xuất cũ chưa có bảng độ phủ theo mã.')
    if data.empty: st.info('Mã này không có dữ liệu trong khoảng đã chọn.'); st.stop()
    last=data.iloc[-1]
    st.header(f'{symbol} · {names.get(symbol,"Chỉ số thị trường")}')
    st.caption(f'Phiên cuối: {last.trade_date} · Sàn: {last.exchange_name} · Ngành: {last.sector_name} · Niêm yết: {last.listed_date}')
    if pd.notna(last.delisted_date): st.warning(f'Danh mục ghi nhận hủy giao dịch: {last.delisted_date}; phiên cuối: {last.last_trading_date}.')
    for col,label,value in zip(st.columns(4),['Đóng cửa','Biến động phiên','Khối lượng','Nến phút nguồn'],[fmt(last.close),fmt(last.change_pct)+'%',fmt(last.volume,0),fmt(last.bar_count,0)]): col.metric(label,value)
    st.caption(f'O/H/L: {fmt(last.open)} / {fmt(last.high)} / {fmt(last.low)} · Tham chiếu {last.reference_date} · GTGD ước tính {fmt(last.estimated_traded_value_vnd,0)} VND')
    candle(data)
    tab1,tab2,tab3=st.tabs(['Trong ngày','Phân tích rủi ro','Lịch sử & CSV'])
    with tab1:
        minute_day=st.selectbox('Phiên nến phút',sorted(data.trade_date.unique()),index=len(data)-1)
        minute=cached_intraday(signature,symbol,last.market_type,minute_day)
        if minute.empty: st.info('Không có nến phút cho phiên này.')
        else:
            st.caption('Giờ Việt Nam (UTC+7). Khoảng trống không được tự điền nến.')
            minute = minute.copy()
            minute['local_time'] = minute.local_time.dt.tz_localize(None)
            candle(minute,'local_time',False)
    with tab2:
        close=data.set_index('trade_date').close
        drawdown=(close/close.cummax()-1)*100
        # Shared-session returns remain NaN across absent reference sessions.
        returns=data.change_pct.dropna()
        cols=st.columns(3)
        cols[0].metric('Lợi suất giá trong khoảng',fmt((close.iloc[-1]/close.iloc[0]-1)*100)+'%')
        cols[1].metric('Sụt giảm lớn nhất trong khoảng',fmt(drawdown.min())+'%')
        cols[2].metric('Độ lệch chuẩn biến động phiên',fmt(returns.std())+'%')
        st.caption(f'{len(returns)} biến động phiên hợp lệ. Không thường niên hóa; không gồm cổ tức/phí. Đỉnh dùng các quan sát trong khoảng chọn.')
        chart(px.area(x=drawdown.index,y=drawdown.values,labels={'x':'Ngày','y':'Sụt giảm từ đỉnh (%)'}))
    with tab3:
        export=data[['trade_date','symbol','open','high','low','close','volume','bar_count','reference_date','change_pct','ma20','estimated_traded_value_vnd']]
        st.dataframe(export,hide_index=True,width='stretch')
        st.download_button('Tải CSV đúng khoảng lọc',export.to_csv(index=False).encode('utf-8-sig'),file_name=f'{symbol}_{a}_{b}.csv',mime='text/csv')

elif page=='So sánh':
    symbols=st.multiselect('Tối đa 3 cổ phiếu',sorted(daily.loc[daily.market_type.eq('STOCK'),'symbol'].unique()),default=['ACB','FPT'],max_selections=3)
    benchmark=st.selectbox('Chỉ số đối chiếu',['VNINDEX','VN30','Không'])
    selected=symbols+([] if benchmark=='Không' else [benchmark])
    if not selected: st.info('Chọn ít nhất một mã.'); st.stop()
    base,performance=compare(daily,selected,a,b)
    if base is None: st.warning('Không có phiên cơ sở chung cho tất cả mã trong khoảng này.'); st.stop()
    st.caption(f'Cùng mốc {base}: 0%. Khoảng thiếu dữ liệu để trống; chưa điều chỉnh cổ tức và sự kiện doanh nghiệp.')
    chart(px.line(performance,labels={'value':'Thay đổi từ mốc (%)','trade_date':'Ngày','symbol':'Mã'}),490)
    summary=[]
    for s in selected:
        series=performance[s].dropna()
        summary.append({'Mã':s,'Ngày cơ sở':base,'Ngày cuối có dữ liệu':series.index[-1],'Lợi suất giá (%)':series.iloc[-1],'Số phiên có giá':len(series)})
    st.dataframe(pd.DataFrame(summary),hide_index=True,width='stretch')
    st.header('Tương quan biến động phiên')
    pivot=window[window.symbol.isin(selected)].pivot(index='trade_date',columns='symbol',values='change_pct')
    common=pivot.reindex(columns=selected).dropna()
    st.caption(f'Tính Pearson trên {len(common)} phiên có biến động hợp lệ cho tất cả mã. Tối thiểu 3 phiên; chuỗi hằng có tương quan N/A.')
    if len(common)>=3: chart(px.imshow(common.corr(),zmin=-1,zmax=1,color_continuous_scale='RdBu',text_auto='.2f'))
    else: st.info('Chưa đủ phiên chung để tính tương quan.')

else:
    st.header('Chất lượng & nguồn gốc snapshot')
    for col,label,value in zip(st.columns(4),['Dòng ngày toàn snapshot','Mã cổ phiếu','Ngày quan sát','Nến phút'],[f'{len(daily):,}',f'{daily[daily.market_type.eq("STOCK")].symbol.nunique():,}',str(daily.trade_date.nunique()),f'{meta["intraday_rows"]:,}']): col.metric(label,value)
    stock_ids=set(daily.loc[daily.market_type.eq('STOCK'),'symbol'])
    matched=len(stock_ids & set(dim.symbol))
    st.success(f'Nối danh mục: {matched}/{len(stock_ids)} mã cổ phiếu xuất hiện trong Gold. Không phải độ phủ toàn thị trường.')
    kind=st.multiselect('Loại dữ liệu',['STOCK','INDEX'],default=['STOCK','INDEX'])
    coverage=window[window.market_type.isin(kind)].groupby(['trade_date','market_type'],as_index=False).agg(symbols=('symbol','nunique'),bars=('bar_count','sum'))
    for metric,label in [('symbols','Số mã có dữ liệu'),('bars','Tổng nến phút nguồn')]: chart(px.line(coverage,x='trade_date',y=metric,color='market_type',labels={metric:label,'trade_date':'Ngày'}),280)
    st.caption('Độ phủ theo loại dữ liệu và khoảng ngày; không áp dụng bộ lọc sàn cho hai biểu đồ trên.')
    if quality is not None:
        st.header('Độ phủ từng mã')
        q = quality[quality.market_type.isin(kind) &
                    (quality.exchange_name.isin(exchanges) | quality.market_type.eq('INDEX'))]
        choices = sorted(q.symbol.unique())
        if choices:
            chosen = st.selectbox('Kiểm tra mã', choices, index=choices.index('ACB') if 'ACB' in choices else 0)
            detail = q[q.symbol.eq(chosen)].sort_values('trade_date')
            statuses = {'AVAILABLE':'Có nến','MISSING_DATA':'Thiếu toàn thị trường',
                        'MISSING_EXCHANGE':'Thiếu trên sàn','NEEDS_REVIEW':'Cần kiểm tra riêng mã',
                        'OUTSIDE_LISTING':'Ngoài thời gian niêm yết','HOLIDAY':'Nghỉ lễ','WEEKEND':'Cuối tuần'}
            for col, code in zip(st.columns(3), ['AVAILABLE','MISSING_DATA','NEEDS_REVIEW']):
                col.metric(statuses[code], int(detail.data_status.eq(code).sum()))
            if st.checkbox('Chỉ xem ngày cần kiểm tra', value=True):
                detail = detail[detail.data_status.isin(['NEEDS_REVIEW','MISSING_DATA','MISSING_EXCHANGE'])]
            view = detail[['trade_date','symbol','bar_count','data_status']].copy()
            view['data_status'] = view.data_status.map(statuses)
            view.columns = ['Ngày','Mã','Số nến phút','Trạng thái']
            st.dataframe(view, hide_index=True, width='stretch')
            st.download_button('Tải độ phủ CSV', view.to_csv(index=False).encode('utf-8-sig'),
                               file_name=f'coverage_{chosen}_{a}_{b}.csv', mime='text/csv')
    review=calendar[calendar.trade_date.between(a,b)&calendar.exchange_name.isin(exchanges)]
    st.header('Lịch & ngày cần điều tra')
    st.dataframe(review[review.data_status.eq('investigate_no_data') | review.schedule_status.eq('holiday')],hide_index=True,width='stretch')
    st.caption('Ngày thường thiếu dữ liệu không tự coi là ngày nghỉ. Lịch này không chứng minh độ phủ theo từng mã.')
    st.write('Spark tổng hợp gần nhất (giờ VN):',str(pd.to_datetime(daily.updated_at,utc=True).max().tz_convert('Asia/Ho_Chi_Minh')))
    with st.expander('Metadata & phương pháp'):
        st.json(meta)
        st.markdown('MA20: 20 quan sát gần nhất, tính trước lọc ngày. Biến động phiên: cùng phiên trước có trong Gold; thiếu tham chiếu giữ N/A. So sánh: cùng ngày cơ sở. Phân ngành thiếu giữ nhóm riêng. Chưa có giá điều chỉnh, vốn hóa, dòng tiền ngoại hoặc dữ liệu lệnh: không suy diễn các chỉ tiêu đó.')
