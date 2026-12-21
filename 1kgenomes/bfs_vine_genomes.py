#!/usr/bin/env python


import ndcctools.taskvine as vine
import random
import argparse
import getpass
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from tpheft import TaskVineBaseline


if __name__ == "__main__":
    parser = argparse.ArgumentParser(
        prog="vine_genomes.py",
        formatter_class=argparse.ArgumentDefaultsHelpFormatter,
    )

    parser.add_argument(
        "--num-chr",
        nargs="?",
        type=int,
        help="number of chromosome files (sub workflows)",
        default=1,
    )

    parser.add_argument(
        "--num-individuals",
        nargs="?",
        type=int,
        help="number of individuals tasks to split the input",
	    default=3
    )

    parser.add_argument(
        "--name",
        nargs="?",
        type=str,
        help="name to assign to the manager.",
        default=f"vine-blast-{getpass.getuser()}",
    )
    parser.add_argument(
        "--port",
        nargs="?",
        type=int,
        help="port for the manager to listen for connections. If 0, pick any available.",
        default=9123,
    )

    TaskVineBaseline.add_arguments(parser)
    args = parser.parse_args()

    m = vine.Manager(port=args.port)
    m.set_name(args.name)
    

    m.tune("wait-for-workers", 5)
    tpheft = TaskVineBaseline() if args.tpheft_profile or args.tpheft_list_tasks else None
    submit = tpheft.submit if tpheft else m.submit
#    m.tune("hungry-internal", 1)
 #   m.tune("hungry-minimum-factor",1)
  #  m.tune("hungry-minimum", 3)

    eas = m.declare_file("EAS")
    columns = m.declare_file("columns.txt")
    individuals_exec = m.declare_file("bin/individuals.py")
    individuals_merge_exec = m.declare_file("bin/individuals_merge.py")
    sifting_exec = m.declare_file("bin/sifting.py")
    mut_overlap_exec = m.declare_file("bin/mutation_overlap.py")
    frequency_exec = m.declare_file("bin/frequency.py")
    
    subgraph_priority = 1

    cat_arr=['aaa', 'bbb', 'ccc', 'ddd', 'eee', 'fff', 'ggg', 'hhh', 'iii', 'jjj', 'kkk', 'lll']

    for chr_num in range(1, args.num_chr + 1):

        chr_file_str = f"ALL.chr{chr_num}.250000.vcf"
        sift_file_str = f"ALL.chr{chr_num}.phase3_shapeit2_mvncall_integrated_v5.20130502.sites.annotation.vcf"

        #chr_file = m.declare_file(chr_file_str, cache=True)
        sift_file = m.declare_file(sift_file_str, cache=True)

        individuals_outputs = []

        for i in range(1, (args.num_individuals*100)+1, 100):
            output_file = m.declare_temp() #m.declare_temp(f"chr{chr_num}n-{i}-{i+100}.tar.gz")

            t = vine.Task(
                command=f"./individuals.py /groups/dthain/users/cthoma26/annotations/1kgenomes/{chr_file_str} {chr_num} {i} {i+100} 6000",
                inputs= {
        #            chr_file: {"remote_name" : chr_file_str},
                    individuals_exec: {"remote_name" : "individuals.py"},
                    columns: {"remote_name" : "columns.txt"},
                },
                outputs = {
                    output_file: {"remote_name" : f"chr{chr_num}n-{i}-{i+100}.tar.gz"},
                },
                priority=1000,
                memory=1000,
                disk=5000,
                cores=6
            )
            t.worker_selection_algorithm = 2
            individuals_outputs.append(output_file)

            submit(t)
            if not tpheft:
                print(f"submitted task {t.id}: {t.command}")

        merge_output = m.declare_temp() #m.declare_temp(f"chr{chr_num}n.tar.gz")
        merge = vine.Task(
            command=f"./individuals_merge.py {chr_num} {' '.join([f'chr{chr_num}n-{i}-{i+100}.tar.gz' for i, o in enumerate(individuals_outputs)])}",
            inputs={o: {"remote_name" : f"chr{chr_num}n-{i}-{i+100}.tar.gz"} for i, o in enumerate(individuals_outputs)} | {individuals_merge_exec: {"remote_name" : "individuals_merge.py"}},
            outputs={merge_output: {"remote_name" : f"chr{chr_num}n.tar.gz"}},
            priority=900,
            disk=5000,
            cores=12
        )
        submit(merge)

        sift_output = m.declare_temp() # m.declare_temp(f"sifted.SIFT.chr{chr_num}.txt")
        sift = vine.Task(
            command=f"./sifting.py {sift_file_str} {chr_num}",
            inputs={
                sift_file: {"remote_name" : sift_file_str},
                sifting_exec: {"remote_name" : "sifting.py"},
            },
            outputs={
                sift_output: {"remote_name" : f"sifted.SIFT.chr{chr_num}.txt"},
            },
            priority=800,
            cores=12,
        )
        submit(sift)

        mut_output = m.declare_file(f"chr{chr_num}-EAS")
        mutation = vine.Task(
            command=f"./mutation_overlap.py -c {chr_num} -pop EAS",
            inputs={
                merge_output: {"remote_name" : f"chr{chr_num}n.tar.gz"},
                sift_output: {"remote_name" : f"sifted.SIFT.chr{chr_num}.txt"},
                mut_overlap_exec: {"remote_name" : "mutation_overlap.py"},
                eas: {"remote_name" : "EAS"},
            },
            outputs={
                mut_output: {"remote_name" : mut_output.source(), "failure_only" : True},
            },
            priority=700,
            cores=12
        )
        submit(mutation)

        frequency_output = m.declare_file(f"chr{chr_num}-EAS-freq")
        frequency = vine.Task(
            command=f"./frequency.py -c {chr_num} -pop EAS",
            inputs={
                eas: {"remote_name" : "EAS"},
                merge_output: {"remote_name" : f"chr{chr_num}n.tar.gz"},
                columns: {"remote_name" : "columns.txt"},
                sift_output: {"remote_name" : f"sifted.SIFT.chr{chr_num}.txt"},
                frequency_exec: {"remote_name" : "frequency.py"},
            },
            outputs={
                frequency_output: {"remote_name" : frequency_output.source(), "failure_only" : True},
            },
            priority=600,
            cores=12,
        )
        submit(frequency)

    if tpheft:
        tpheft.run(m, args)
        if args.tpheft_list_tasks:
            sys.exit(0)

        subgraph_priority += 100

    print(f"TaskVine listening for workers on {m.port}")

    print("Waiting for tasks to complete...")
    while not m.empty():
        t = m.wait(5)
        if t:
            if t.successful():
                print(f"task {t.id} result: {t.std_output}")
            elif t.completed():
                print(
                    f"task {t.id} completed with an executin error, exit code {t.exit_code}"
                )
            else:
                print(f"task {t.id} failed with status {t.result}")

    print("all tasks complete!")
# vim: set sts=4 sw=4 ts=4 expandtab ft=python:
