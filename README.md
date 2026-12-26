<a className="gh-badge" href="https://datahub.io/core/london-population"><img src="https://badgen.net/badge/icon/View%20on%20datahub.io/orange?icon=https://datahub.io/datahub-cube-badge-icon.svg&label&scale=1.25" alt="badge" /></a>

London had 9.12 million people in mid-2025, down 27,000 on a year earlier but far above the low of 6.7 million in 1988. Population of Greater London each year from 1961 to 2025, from the Office for National Statistics, plus an older projection to 2050 that has been overtaken.

## Data

- `data/london-population-history.csv`: the number of people in Greater London on 30 June of each year, 1961 to 2025. The date column writes each year as 1 January.
- `data/london-population-projection.csv`: a Greater London Authority projection to 2050 made from 2016 figures (central trend). **It has been overtaken**: it put London at 9.65 million in 2025, half a million more than the ONS now estimates. It is kept for the record, not as a forecast.

## Where the figures come from

- **2011 to 2025**: [ONS mid-year estimates, mid-2025 edition](https://www.ons.gov.uk/peoplepopulationandcommunity/populationandmigration/populationestimates/datasets/estimatesofthepopulationforenglandandwales), table MYE4. These include the ONS's later revisions, so 2012 to 2015 differ slightly from earlier versions of this dataset.
- **1981 to 2010**: [ONS regional time series](https://www.ons.gov.uk/peoplepopulationandcommunity/populationandmigration/populationestimates/datasets/estimatesofthepopulationforenglandandwales/regionalpopulationestimatesforenglandandwales1971to2023editionofthisdataset).
- **1961 to 1980**: unchanged from the [London Datastore's copy of the ONS estimates](https://data.london.gov.uk/download/office-national-statistics-ons-population-estimates-borough/20dc1341-e74a-4e20-b1ff-a01c45e9fa10/ons-mye-population-totals.xls), rounded to the nearest thousand up to 1970 and the nearest hundred after that.
- **Projection**: [Greater London Authority projections](https://data.london.gov.uk/dataset/projections), which refuse automated downloads, so the file is a fixed copy.

The history was last updated on 26 December 2026. It is not on a timer: the ONS publishes a new year each July, and `python scripts/population.py` (no extra packages needed) brings the file up to date.

### License

Open Government Licence


> You are encouraged to use and re-use the Information that is available under this licence freely and flexibly, with only a few conditions.
Using Information under this licence
>Use of copyright and database right material expressly made available under this licence (the 'Information') indicates your acceptance of the terms and conditions below.
> The Licensor grants you a worldwide, royalty-free, perpetual, non-exclusive licence to use the Information subject to the conditions below.
> This licence does not affect your freedom under fair dealing or fair use or any other copyright or database right exceptions and limitations.

You may find further information [here](http://www.nationalarchives.gov.uk/doc/open-government-licence/version/3/)
