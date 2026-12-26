import org.apache.flink.table.api.bridge.java.StreamTableEnvironment
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment
def env=StreamExecutionEnvironment.getExecutionEnvironment()
env.setParallelism(1)
def t=StreamTableEnvironment.create(env)
t.createTemporaryView("events", t.fromDataStream(env.fromSequence(1L,10L)).as("id",new String[0]))
def ops=[]
def x="REGEXP_REPLACE(CAST(id AS STRING), '[13579]', 'x')"
def queries=["SELECT CHAR_LENGTH($x) FROM events","SELECT CHAR_LENGTH($x), POSITION('x' IN $x), POSITION('2' IN $x) FROM events","SELECT CHAR_LENGTH($x), POSITION('2' IN $x) FROM events WHERE $x LIKE 'x%'"]
for(def sql:queries){
def tr=t.toDataStream(t.sqlQuery(sql)).transformation
while(!tr.name.startsWith("Calc"))tr=tr.inputs[0]
def g=tr.operatorFactory.generatedClass
def code=g.code.replace('if (this instanceof org.apache.flink.streaming.api.operators.AbstractStreamOperator)', 'if (false)').replace('this.setup(task, config, output);','').replace('output.collect(outElement.replace(out));','rows++; for(int k=0;k<out.getArity();k++) sum=sum*31L+out.getInt(k);')
println "calls="+code.count("SqlFunctionUtils.regexpReplace")+" "+sql
code=code.substring(0,code.lastIndexOf('}'))+'''
 public long rows,sum;
 public long bench(int n) throws Exception {
 rows=0; sum=0;
 org.apache.flink.table.data.GenericRowData row=new org.apache.flink.table.data.GenericRowData(1);
 org.apache.flink.streaming.runtime.streamrecord.StreamRecord rec=new org.apache.flink.streaming.runtime.streamrecord.StreamRecord(row);
 long start=System.nanoTime();
 for(long i=2750000;i<2750000+n;i++){row.setField(0,Long.valueOf(i));processElement(rec);}
 return System.nanoTime()-start;
 }
}'''
def cls=org.apache.flink.table.runtime.generated.CompileUtils.compile(this.class.classLoader,g.className,code)
ops.add(cls.declaredConstructors[0].newInstance([g.references,null,null,null,null] as Object[]))
}
for(int i=0;i<12;i++)for(int j=0;j<3;j++){
 int k=(i+j)%3
 def op=ops[k]
 long ns=op.bench(500000)
 println "$i,$k,$ns,"+op.rows+","+op.sum
}
