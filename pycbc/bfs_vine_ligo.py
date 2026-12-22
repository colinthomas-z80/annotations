import ndcctools.taskvine as vine
import argparse
import numpy as np
import os
import make_inference
import sys
from functools import partial
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from tpheft import TaskVineBaseline
            
#env_get = "source ~/.bashrc ; "  + "source /groups/dthain/users/cthoma26/annotations/pycbc/env/bin/activate ;"
env_get = "source /groups/dthain/users/cthoma26/annotations/pycbc/env/bin/activate ;"

def make_inference_job(m, coinc_f, coincident_events_file, tpheft=None):
    deps = make_inference.make_scripts_ext(coincident_events_file, "wf")
    if not deps:
        return

    data_file_number, chunk_number = make_inference.coincidence_ids(coincident_events_file)
    submit_inference = partial(tpheft.submit, stage="inference") if tpheft else m.submit
    submit_collection = partial(tpheft.submit, stage="collection") if tpheft else m.submit

    h1_data = m.declare_file(f"data/H1_strain_{data_file_number}.gwf")
    l1_data = m.declare_file(f"data/L1_strain_{data_file_number}.gwf")
    sampler_ini = m.declare_file("inference/emcee.ini")
    priors_ini = m.declare_file("inference/gw150914_like.ini")

    inference_outputs = []
    inference_outnames = []
    for segment, (data_config_path, run_script_path) in enumerate(deps):
        run_script = m.declare_file(run_script_path)
        print(run_script.source())
        data_config = m.declare_file(data_config_path)

        output = m.declare_temp()#declare_file(f"inference_{data_file_number}_{chunk_number}_{segment}.hdf")
        inference_outputs.append(output)
        inference_outnames.append(f"inference_{data_file_number}_{chunk_number}_{segment}.hdf")
        t = vine.Task(
            command = (f"{env_get}"
                f"./{run_script.source().split('/')[-1]}"),
            inputs = {
                    sampler_ini: {"remote_name": "emcee.ini"},
                    priors_ini: {"remote_name": "gw150914_like.ini"},
                    data_config: {"remote_name": data_config.source().split('/')[-1]},
                    run_script: {"remote_name": run_script.source().split('/')[-1]},
                    h1_data: {"remote_name": f"H1_strain_{data_file_number}.gwf"},
                    l1_data: {"remote_name": f"L1_strain_{data_file_number}.gwf"},
                    coinc_f: {"remote_name": coincident_events_file.split('/')[-1]}
                },
            priority=10,
            #disk=24999,
            cores=12,
            outputs = {output: {"remote_name": f"inference_{data_file_number}_{chunk_number}_{segment}.hdf"}}
        )
        submit_inference(t)

    if len(inference_outputs):
        collect_inferences = vine.Task(
                command = (f"{env_get}"
                    f"ls *.hdf | while read f; do cat $f >> collected_inferences_{data_file_number}_{chunk_number}; done;"),
                    inputs = {
                        i:{"remote_name":inference_outnames[n]} for n,i in enumerate(inference_outputs)
                        },
                    outputs = { 
                        m.declare_file(f"collected_inferences_{data_file_number}_{chunk_number}") : {"remote_name":f"collected_inferences_{data_file_number}_{chunk_number}"}
                        },
                    cores=4,
                    priority=1,
                )
        submit_collection(collect_inferences)
    if tpheft:
        tpheft.dispatch_new_tasks(m, {coinc_f: os.path.getsize(coincident_events_file)})

def main():
    parser = argparse.ArgumentParser(description="TaskVine Gravitational Wave Analysis")
    parser.add_argument("--data-dir", type=str, required=True, help="Path to data directory, will glob *.hdf5")
    parser.add_argument("--match-template-range", type=str, required=True, help="Range of templates to search, e.g., '5-10'")
    parser.add_argument("--template-step", type=float, default=1.0, help="Step size for template masses")
    parser.add_argument("--template-split", type=int, default=0, help="Number of templates to process per job")
    parser.add_argument("--port", type=int, default=9129, help="Manager port (0 selects a free port)")
    TaskVineBaseline.add_arguments(parser)
    args = parser.parse_args()

    if args.template_split == 0:
        args.template_split = int(args.match_template_range.split('-')[1]) - int(args.match_template_range.split('-')[0])


    data_files = [f for f in os.listdir(args.data_dir) if f.endswith(".hdf5")]

    m = vine.Manager(port=args.port)

    m.tune("wait-for-workers",10)
    tpheft = TaskVineBaseline() if args.tpheft_profile or args.tpheft_list_tasks else None
    submit = tpheft.submit if tpheft else m.submit
    if tpheft:
        data_files.sort()
    #m.tune("hungry-internal",True)
    #m.tune("hungry-minimum-factor", 1)
    #m.tune("hungry-minimum", 10)

    match_strain = m.declare_file("match_strain.py")
    coincidence = m.declare_file("coincidence.py")
    inference = m.declare_file("make_inference.py")

    pycbc_virtualenv = "/groups/dthain/users/cthoma26/annotations/pycbc/env"

    match_outputs = {}

    for data_file in data_files:
        data_path = os.path.join(args.data_dir, data_file)
        input_file = m.declare_file(data_path)

        template_start, template_end = map(int, args.match_template_range.split('-'))
        templates = np.arange(template_start, template_end, args.template_split)
        template_chunks = [templates[i:i + args.template_split] for i in range(0, len(templates), args.template_split)]

        for chunk_id, template_chunk in enumerate(template_chunks):
            output_file = m.declare_temp()
            t = vine.Task(
                command = (f"{env_get}"
                    "python match_strain.py " 
                    f" --input-file {data_file.split('/')[-1]} " 
                    f" --channel {data_file.split('_')[0]} " 
                    f" --template-range {int(template_chunk[0])}-{(int(template_chunk[-1]) + 1)} " 
                    f" --template-step {args.template_step} " 
                    f" --output-file {data_file.split('.')[0]}_match_{chunk_id}.csv"
                    ),
                inputs = {match_strain : {"remote_name": "match_strain.py"}, input_file: {"remote_name": data_file.split('/')[-1]}},
                outputs={output_file: {"remote_name": f"{data_file.split('.')[0]}_match_{chunk_id}.csv"}},
                priority=10000,
                cores=4,
                #disk=10000,
            )
            
            if data_file in match_outputs.keys():
                match_outputs[data_file] += [output_file]
            else:
                match_outputs[data_file] = [output_file]
            submit(t)

    coincident_outputs = set()
    for data_file in data_files:
        for chunk_id, template_chunk in enumerate(template_chunks):
            if data_file.split('_')[0] == "L1":
                l1_trig_file = match_outputs[data_file][chunk_id]
                l1_src = f"{data_file.split('.')[0]}_match_{chunk_id}.csv"
                h1_src = "H1" + l1_src[2:]
                h1_data = "H1" + data_file[2:]
                h1_trig_file = match_outputs[h1_data][chunk_id]
                coincident_output_file = m.declare_file(f"{data_file[3:].split('.')[0]}_{chunk_id}_coincident_events.csv")

                t_coincidence = vine.Task(
                    command = (f"{env_get}"
                        "python coincidence.py "
                        f" --h1-trig {h1_src}"
                        f" --l1-trig {l1_src}"
                        f" --output-file {coincident_output_file.source()}"
                    ),
                    inputs = {coincidence: {"remote_name": "coincidence.py"}, h1_trig_file: {"remote_name": h1_src}, l1_trig_file: {"remote_name": l1_src}},
                    outputs={coincident_output_file: {"remote_name": coincident_output_file.source()}},
                    cores=1,
                    priority=500,
                    #disk=5000,
                )
                coincident_outputs.add(coincident_output_file)
                submit(t_coincidence)
    if tpheft:
        tpheft.run(m, args, dynamic_stages=("inference", "collection"))
        if args.tpheft_list_tasks:
            return
        print(f"TaskVine listening for workers on {m.port}", flush=True)

    print("Waiting for tasks to complete...")
    while not m.empty():
        t = m.wait(5)
        if t:
            print(f"task {t.id} result: {t.std_output}")
            if t.successful():
                for (output, x, y) in t._tracked_outputs:
                    if output in coincident_outputs:
                        print(f"Coincident events file generated: {output.source()}")
                        make_inference_job(m, output, output.source(), tpheft)

    print("all tasks complete!")


if __name__ == "__main__":
    main()

