"""Independent Great Expectations validation of a published JSON or JSONL dataset."""
import argparse,json
from dataflowiq.cli import load_records
def main():
    import great_expectations as gx
    import pandas as pd
    p=argparse.ArgumentParser();p.add_argument("file");p.add_argument("--primary-key",required=True);a=p.parse_args()
    df=pd.DataFrame(load_records(a.file))
    context=gx.get_context(mode="ephemeral")
    datasource=context.data_sources.add_pandas(name="dataflow")
    asset=datasource.add_dataframe_asset(name="published")
    batch_def=asset.add_batch_definition_whole_dataframe("whole")
    suite=context.suites.add(gx.ExpectationSuite(name="publication"))
    suite.add_expectation(gx.expectations.ExpectColumnValuesToNotBeNull(column=a.primary_key))
    suite.add_expectation(gx.expectations.ExpectColumnValuesToBeUnique(column=a.primary_key))
    validation=context.validation_definitions.add(gx.ValidationDefinition(name="publication",data=batch_def,suite=suite))
    result=validation.run(batch_parameters={"dataframe":df})
    print(json.dumps({"success":bool(result.success)}))
    if not result.success: raise SystemExit(1)
if __name__=="__main__":main()
