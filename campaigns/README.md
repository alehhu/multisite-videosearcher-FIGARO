# Campaigns

A campaign is a list of runs of ONE site alone, run one after the other by
`scripts/run-campaign.sh campaigns/<file>.txt` (in tmux, with the link to the other site
down). Format, one item per line, `#` starts a comment:

    site cloud                                # the server it is meant for
    placement placements/split-ffmpeg1.yaml   # which stages run on this site
    dispatch on                               # on (default) or off
    <run> <replicas> <concurrency> <minutes>

- `replicas`: fixed replicas of the stages of this site, e.g. `ffmpeg2=3,deepspeech=3,grep=1`
  (the agents are off during a campaign).
- `concurrency`: jobs always inside the site (`scripts/site_load.py`): enough to keep every
  replica busy, so about 3 × the replicas of the busiest stage.
- `minutes`: how long new jobs are sent; the first 2 minutes are left out of the service
  times. Each run also takes 1-2 minutes of setup and of last jobs (Milan, 1 to 9 replicas: 2 h 41 min).

`--dry-run` prints the runs and the expected duration without starting anything.

| file | site | what |
|---|---|---|
| `milan-profiling.txt` | cloud | ffmpeg2 and deepspeech together with 1 to 9 replicas each |
| `modena-profiling.txt` | edge | ffmpeg0 and ffmpeg1 with 1 to 4 replicas, librosa with 1 to 8 |
| `toy-milan.txt`, `toy-modena.txt` | | short check of the whole procedure (about 30 minutes) |
