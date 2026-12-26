import java.util.zip.*
@groovy.transform.CompileStatic
class Mem extends URLClassLoader {
 Map<String,byte[]> data=[:]
 Mem(URL[] urls,ClassLoader parent,String jar){
  super(urls,parent)
  def z=new ZipFile(jar)
  def s=new ZipInputStream(z.getInputStream(z.getEntry("flink-table-planner.jar")))
  for(def e=s.nextEntry;e!=null;e=s.nextEntry)if(!e.directory)data[e.name]=s.readAllBytes()
  s.close(); z.close()
 }
 protected Class findClass(String n){
   byte[] b=data[n.replace('.','/')+'.class']
   if(b!=null)return super.defineClass(n,b,0,b.length)
   return super.findClass(n)
 }
 public URL findResource(String n){
   if(data.containsKey(n))return memoryURL(n,data[n])
   return super.findResource(n)
 }
 static URL memoryURL(String n,byte[] bytes){
   new URL(null,"memory:/"+n,new URLStreamHandler(){
    protected URLConnection openConnection(URL u){
     new URLConnection(u){
      void connect(){}
      InputStream getInputStream(){new ByteArrayInputStream(bytes)}
     }
    }
   })
 }
 public Enumeration<URL> findResources(String n){
   def list=Collections.list(super.findResources(n))
   if(data.containsKey(n))list.add(memoryURL(n,data[n]))
   return Collections.enumeration(list)
 }
}
def cl=new Mem(args[1].split(':').collect{new File(it).toURI().toURL()} as URL[],this.class.classLoader,args[0])
Thread.currentThread().contextClassLoader=cl
new GroovyShell(cl).evaluate(args[2])
