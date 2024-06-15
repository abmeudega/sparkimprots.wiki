import java.sql.Date
import java.time.{LocalDate, Period}
import java.time.LocalDateTime
import java.time.format.DateTimeFormatter
import com.google.gson.Gson
import scala.collection.mutable
import java.util.Properties
import org.apache.spark.SparkContext._
import org.apache.spark.SparkConf
import org.apache.spark.sql.{DataFrame, SparkSession}
import java.io.File
import com.microsoft.azure.sqldb.spark.config.Config
import java.util.Properties
import org.apache.spark.sql.Encoders
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._
import org.apache.spark.sql.types._
import java.text.SimpleDateFormat
import java.util.{Calendar, Date, TimeZone, Properties}
import java.time._
import java.time.temporal.ChronoUnit;
import java.util.Date
import com.microsoft.azure.sqldb.spark.config.Config
import com.microsoft.azure.sqldb.spark.connect._
import org.apache.spark.sql.SaveMode
import java.util.Properties






val currentDateTime = Instant.now
val zone = ZoneId.of("+05:30")
var dateTimePattern = "yyyy-MM-dd HH:mm:ss"
var datetimeFormatter = DateTimeFormatter.ofPattern(dateTimePattern)
var currentDateTimeIst=datetimeFormatter.format(currentDateTime.atZone(zone))
var DateTimeIstold=datetimeFormatter.format(currentDateTime.atZone(zone).minusDays(7))
var DateTimeLowerBound=datetimeFormatter.format(currentDateTime.atZone(zone).minusDays(8))
var previousdaate=datetimeFormatter.format(currentDateTime.atZone(zone).minusDays(1))







val jdbcUsername = dbutils.secrets.get(scope = "xyz-dev", key = "xyz-admin-user") 
val jdbcPassword = dbutils.secrets.get(scope = "xyz-dev", key = "xyz-admin-pwd")
val jdbcHostname = "saciii-com-xyz.database.windows.net"
val jdbcPort = 1433
val jdbcDatabase = "sachi"
 
// Create the JDBC URL without passing in the user and password parameters.
val jdbcUrl = s"jdbc:sqlserver://${jdbcHostname}:${jdbcPort};database=${jdbcDatabase}"
 
// Create a Properties() object to hold the parameters.
 
val connectionProperties = new Properties()
 
connectionProperties.put("user", s"${jdbcUsername}")
connectionProperties.put("password", s"${jdbcPassword}")


val driverClass = "com.microsoft.sqlserver.jdbc.SQLServerDriver"
connectionProperties.setProperty("Driver", driverClass)




spark.conf.set(
"fs.azure.account.key.xyzsaciicontaonername.blob.core.windows.net",
"connectionstringpastepaste")


read file dyanamically 

val Stockfile = "wasbs://sapbisftpserver@xyzdsaci.blob.core.windows.net/xyz/"+yearCurrentDateTime+"/"+monthCurrentDateTime+"/"+PreviousCurrentDateTime+"/*.csv"


val stockInput = spark.read
  .option("header", "true")
  .option("inferSchema", "true")
  .format("com.databricks.spark.csv")
  .load(Stockfile)
stockInput.createOrReplaceTempView("stockInput")



#save the ouput and make it in one file

val outputPath="wasbs://dailyextract@container.blob.core.windows.net/xyz/"
val folderName="Archive/"
val fullPath=outputPath+folderName
val fileName="AcoeMetahos_"+Filedate
 
dbutils.fs.rm(fullPath,true)
Result.coalesce(1).write.format("csv").option("header","true").option("delimiter", ",").mode("overwrite").save(fullPath)
 
var fileNames :List[String]=dbutils.fs.ls(fullPath).map(_.name).toList
//var attachmentFileName=fileName+"_"+generateRandomNumber().toString()
for (name <- fileNames)
{
  if(name.contains("part-"))
  {
    dbutils.fs.mv(fullPath+name,fullPath+fileName+".csv") 
  }
}
var fileNamesUpdated :List[String]=dbutils.fs.ls(fullPath).map(_.name).toList
for (name1 <- fileNamesUpdated)
{
  if(name1.contains(fileName))
  {
    dbutils.fs.cp(fullPath+name1,outputPath)
  }
}
dbutils.fs.rm(fullPath,true)


###mail system to reproters 


val emailToYellowMessangerUrl = "https://urjachatbot.xyz.in/api/engagements/notifications/v2/push?bot=99999"
val attachmentUrl = s"https://metahoscomevhbblb01.blob.core.windows.net/output/xyz/$fileName"+".csv"
 
val postData = s"""{
        "userDetails": {
            "email": "saci@"
        },
        "notification": {
            "subject": "$subjectText",
            "type": "email",
            "freeTextContent": "",
            "sender": "noreply@xyz",
            "attachments": "$attachmentUrl"
        },
        "config": {
            "checkOptIn": false
        },
        "bot": "x9999"
    }"""
 import scalaj.http.{Http, HttpOptions}
 
val response = Http(emailToYellowMessangerUrl).postData(postData)
 .header("Content-Type", "application/json")
 .header("x-auth-token", "asxdasda22222222111111zzzxxxxxxx")
 .option(HttpOptions.readTimeout(10000)).asString

println(response)


###delete old files

var deletefile :List[String]=dbutils.fs.ls(outputPath).map(_.name).filter(_.endsWith(".csv")).toList
println(deletefile(0))
println(deletefile(0).substring(16,20)+"-"+deletefile(0).substring(14,16)+"-"+deletefile(0).substring(12,14))
for(w <- deletefile)
{
  
   val newstr1=w.substring(16,20)+"-"+w.substring(14,16)+"-"+w.substring(12,14)
  
var formatter1=new SimpleDateFormat("yyyy-MM-dd");
var querystartDtTimeNew=formatter1.parse(newstr1).toInstant.toString.replace("T"," ").replace("Z","").replace("00:00:00","")
 
  
  
 if ( querystartDtTimeNew < previousTimeIst   )
  {
     dbutils.fs.rm(outputPath+w,true)
    //println("true")
  }
}

