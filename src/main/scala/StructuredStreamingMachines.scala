import org.apache.spark.sql.streaming.{GroupState, GroupStateTimeout, OutputMode}
import org.apache.spark.sql.{Encoders, SparkSession}
import org.apache.log4j.{Level, Logger}

object StructuredStreamingMachines {

  // Thresholds
  val kritischeTempA = 50d
  val kritischeTempB = 30d

  val kritischeDurchschnittsTempA = 40d
  val kritischeDurchschnittsTempB = 25d

  // State class: keep last 5 temperatures
  case class MachineState(temps: List[Int])

  // Input schema after parsing
  case class MachineInput(machine: String, temp: Int)

  // Output schema
  case class MachineOutput(machine: String, temp: Int, warning: Boolean)

  def warningFunc(a: Double, b: Double, c: Double, d: Double, e: Double,
                   kritTemp: Double, kritAvg: Double): Boolean = {
    if (a > kritTemp) true
    else if (a + b + c + d + e > kritAvg * 5) true
    else false
  }



  def updateMachineState(key: String,
                         inputs: Iterator[MachineInput],
                         state: GroupState[MachineState]): Iterator[MachineOutput] = {
    var currentState = state.getOption.getOrElse(MachineState(Nil))

    inputs.map { input =>
      val updatedTemps = (input.temp :: currentState.temps).take(5)
      currentState = MachineState(updatedTemps)
      state.update(currentState)

      val padded = updatedTemps ++ List.fill(5 - updatedTemps.size)(0)
      val Seq(a, b, c, d, e) = padded.take(5)

      val isWarning = key match {
        case "a" => warningFunc(a, b, c, d, e, kritischeTempA, kritischeDurchschnittsTempA)
        case "b" => warningFunc(a, b, c, d, e, kritischeTempB, kritischeDurchschnittsTempB)
        case _   => throw new IllegalArgumentException(s"Unexpected machine: $key")
      }

      MachineOutput(key, input.temp, isWarning)
    }
  }

  def main(args: Array[String]): Unit = {
    val spark = SparkSession.builder
      .appName("StructuredStreamingMachines")
      .master("local[*]")
      .getOrCreate()

    // Spark-Logs auf WARN setzen
    Logger.getLogger("org").setLevel(Level.WARN)
    Logger.getLogger("akka").setLevel(Level.WARN)

    import spark.implicits._

    // 1. Read from socket
    val lines = spark.readStream
      .format("socket")
      .option("host", "localhost")
      .option("port", 9999)
      .load()

    // 2. Parse input: "a 42" -> (a, 42)
    val machineTemps = lines.as[String]
      .map { line =>
        val parts = line.split("\\s+")
        MachineInput(parts(0), parts(1).toInt)
      }(Encoders.product[MachineInput])

    // 3. Stateful processing: keep last 5 values per machine
    val stateFunc = (key: String, values: Iterator[MachineInput], state: GroupState[MachineState]) =>
      updateMachineState(key, values, state)




    val result = machineTemps
      .groupByKey(_.machine)
      .flatMapGroupsWithState(OutputMode.Append(), GroupStateTimeout.NoTimeout())(stateFunc)



    // 4. Print output
    val query = result.writeStream
      .outputMode("append")
      .format("console")
      .start()

    query.awaitTermination()
  }
}
