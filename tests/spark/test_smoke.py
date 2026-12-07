def test_delta_round_trip(spark):
    spark.createDataFrame([(1, "a")], "id int, v string").write.format("delta").saveAsTable("smoke_t")
    assert spark.table("smoke_t").count() == 1
