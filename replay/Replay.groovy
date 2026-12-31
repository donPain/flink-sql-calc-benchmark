import org.apache.flink.api.common.state.*
import org.apache.flink.table.data.*
import org.apache.flink.table.data.utils.JoinedRowData
import org.apache.flink.table.runtime.typeutils.InternalTypeInfo
import org.apache.flink.table.types.logical.*
import org.apache.flink.table.runtime.generated.*
import org.apache.flink.table.runtime.operators.join.JoinConditionWithNullFilters
import org.apache.flink.table.runtime.operators.join.snapshot.LateralSnapshotJoinOperator
import org.apache.flink.table.runtime.operators.join.temporal.TemporalRowTimeJoinOperator
import org.apache.flink.table.runtime.operators.metrics.SimpleGauge
import org.apache.flink.streaming.api.operators.*
import org.apache.flink.streaming.runtime.streamrecord.StreamRecord
import org.apache.flink.types.RowKind
import org.apache.flink.metrics.SimpleCounter

// One key. State and timer services are test doubles. The two join implementations are Flink 2.4.0.
def setField(obj, String name, value) {
    def f = obj.class.getDeclaredField(name)
    f.accessible = true
    f.set(obj, value)
}
def mapState() {
    def m = new LinkedHashMap()
    return [put:{k,v->m.put(k,v)},get:{k->m.get(k)},remove:{k->m.remove(k)},
            entries:{->m.entrySet()},keys:{->m.keySet()},values:{->m.values()},
            iterator:{->m.entrySet().iterator()},contains:{k->m.containsKey(k)},
            clear:{->m.clear()},isEmpty:{->m.isEmpty()}] as MapState
}
def valueState() {
    def v = null
    return [value:{->v},update:{x->v=x},clear:{->v=null}] as ValueState
}
def fixture(boolean snapshot, int n) {
    def type = InternalTypeInfo.of(RowType.of(new BigIntType(),new BigIntType()))
    def generated = new GeneratedJoinCondition("Test","",new Object[0])
    def cond = [apply:{a,b->true}] as JoinCondition
    def result = new int[n]
    Arrays.fill(result,-2)
    def output = [collect:{rec->
        def row = rec.value
        int id = row.getLong(0) as int
        assert result[id] == -2 : "duplicate payment "+id
        result[id] = row.isNullAt(2) ? -1 : row.getLong(2) as int
    }] as Output
    def op
    long[] clock = [-1L] as long[]
    if (snapshot) {
        op = new LateralSnapshotJoinOperator(true,type,type,1,generated,new boolean[0],0L,null,0L)
        ['buildTableState','buildChangeBuffer','probeBuffer'].each{setField(op,it,mapState())}
        ['bufferedAtWmState','probeBufferSeq','ttlExpiryState'].each{setField(op,it,valueState())}
        def phase = op.class.getDeclaredField('phase').type.enumConstants.find{it.name()=='JOIN'}
        setField(op,'phase',phase)
        setField(op,'currentBuildSideWm',-1L)
        setField(op,'joinCondition',new JoinConditionWithNullFilters(cond,new boolean[0],op))
        setField(op,'nullPaddedBuild',new GenericRowData(2))
        setField(op,'maxFanOutGauge',new SimpleGauge(0L))
        setField(op,'avgFanOutGauge',new SimpleGauge(0.0d))
        ['numUnmatchedProbeRecords','numUnmatchedBuildRetractions'].each{setField(op,it,new SimpleCounter())}
    } else {
        op = new TemporalRowTimeJoinOperator(type,type,generated,1,1,0L,0L,true)
        ['leftState','rightState'].each{setField(op,it,mapState())}
        ['nextLeftIndex','registeredTimer'].each{setField(op,it,valueState())}
        setField(op,'joinCondition',cond)
        setField(op,'rightNullRow',new GenericRowData(2))
        setField(op,'outRow',new JoinedRowData())
        setField(op,'numLateRecordsDropped',new SimpleCounter())
        setField(op,'timerService',[currentWatermark:{->clock[0]}, registerEventTimeTimer:{ns,t->}] as InternalTimerService)
    }
    setField(op,'collector',new TimestampedCollector(output))
    return [op:op,result:result,clock:clock]
}
def record(long id,long time,RowKind kind=RowKind.INSERT) {
    def row = GenericRowData.of(id,time)
    row.setRowKind(kind)
    new StreamRecord(row)
}

// t is payment time in seconds. One hour per version. The fixture starts after bootstrap.
def runDay(int delay, int probeLag, int gap) {
    int n = 86400
    def s = fixture(true,n)
    def e = fixture(false,n)
    int[] latest = new int[n]
    int seen = 0
    s.op.processElement2(record(0,0))
    e.op.processElement2(record(0,0))
    setField(s.op,'currentBuildSideWm',0L)
    if (delay == -1) {
        // Complete dimension history is available before the first payment.
        for(int v=1;v<=23;v++){
            s.op.processElement2(record(v-1,(v-1)*3600000L,RowKind.UPDATE_BEFORE))
            s.op.processElement2(record(v,v*3600000L,RowKind.UPDATE_AFTER))
            e.op.processElement2(record(v,v*3600000L))
            setField(s.op,'currentBuildSideWm',v*3600000L)
        }
        seen=23
    }
    for(int t=0;t<n;t++) {
        int wall = t + probeLag
        int offset = (wall-delay) % 3600
        if(wall >= 3600+delay && offset==0 && seen < 23) {
            s.op.processElement2(record(seen,seen*3600000L,RowKind.UPDATE_BEFORE))
            seen++
            long effective = seen*3600000L
            // The versioned input and latest-value writer get the new version together.
            e.op.processElement2(record(seen,effective))
            setField(s.op,'currentBuildSideWm',effective-1L)
        }
        if(delay>=0 && seen>0 && wall == seen*3600+delay+gap) {
            s.op.processElement2(record(seen,seen*3600000L,RowKind.UPDATE_AFTER))
            setField(s.op,'currentBuildSideWm',seen*3600000L)
        }
        latest[t] = seen
        s.op.processElement1(record(t,t*1000L))
        e.op.processElement1(record(t,t*1000L))
        if(t%60==59) {
            // Both inputs have advanced beyond the prior minute. No late rows.
            e.clock[0] = (t-60L)*1000L
            e.op.onEventTime(null)
        }
    }
    e.clock[0] = n*1000L
    e.op.onEventTime(null)
    [snapshot:s.result,temporal:e.result,latest:latest]
}
def scenarios = [live:[30,0,0],control:[30,0,0],fast:[0,0,0],late:[0,10,0],slow:[60,0,0],split:[30,0,5],preload:[-1,0,0]]
def baseline
boolean details = System.getenv('DETAILS') == '1'
if(details) System.err.println 'scenario,method,payment_id,expected,observed,original'
println 'scenario,method,rows,changed,wrong_version,missing,net_cents,absolute_cents,first_changed_id'
scenarios.each{name,parameters->
    def run = runDay(*parameters)
    if(name=='live') baseline=run
    run.each{method,values->
        int changed=0,wrong=0,missing=0,net=0,gross=0,first=-1
        for(int i=0;i<86400;i++){
            int v=values[i], expected=i.intdiv(3600)
            if(details && (v!=expected || v!=baseline[method][i]))
                System.err.println([name,method,i,expected,v,baseline[method][i]].join(','))
            assert v != -2
            if(v!=baseline[method][i]){if(first<0)first=i;changed++}
            if(v==-1){missing++;continue}
            if(v!=expected)wrong++
            // USD 100 per payment. Alternating 100 and 120 basis points.
            int delta = ((v%2)-(expected%2))*20
            net+=delta
            gross+=Math.abs(delta)
        }
        if(method=='temporal')assert wrong+missing==0
        if(name=='control')assert changed==0
        println([name,method,values.length,changed,wrong,missing,net,gross,first].join(','))
    }
}