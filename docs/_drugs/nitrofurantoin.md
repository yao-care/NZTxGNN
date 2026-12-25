---
layout: default
title: Nitrofurantoin
parent: Model Prediction Only (L5)
nav_order: 325
evidence_level: L5
indication_count: 10
last_modified_at: 2026-11-24
monitor_inn: "NITROFURANTOIN"
predicted_indications: ["rheumatoid arthritis", "autosomal dominant familial hematuria-retinal arteriolar tortuosity-contractures syndrome", "brain small vessel disease 1 with or without ocular anomalies", "diabetic nephropathy", "brachydactyly-syndactyly syndrome", "colobomatous microphthalmia-rhizomelic dysplasia syndrome", "sclerosing cholangitis", "methemoglobinemia, alpha type", "gout", "methemoglobinemia"]
description: "Nitrofurantoin: predicted new indication Rheumatoid arthritis (evidence level L5). In New Zealand: 2 Pharmac Schedule items"
---

# Nitrofurantoin
{: .fs-9 }

Evidence Level: **L5** | Predicted Indications: **10** 
{: .fs-6 .fw-300 }

---

## Table of Contents
{: .no_toc .text-delta }

1. TOC
{:toc}

---

<div id="pharmacist" markdown="1">

## Pharmacist Assessment Report

</div>

## Nitrofurantoin: Rheumatoid arthritis
{: .text-alpha }

## One-Sentence Summary

Nitrofurantoin is an antibacterial drug. The data compiled for this report do not list an approved indication, but its known use is for urinary tract infections.
The TxGNN model predicts it may be effective for **rheumatoid arthritis**, but there are **0 clinical trials** and no publications showing therapeutic benefit.
The literature retrieved mostly describes harms, so the prediction is probably an artifact of the TxGNN model (deep learning): the score may reflect similarities the model learned between related diseases, not biological evidence.

---

## Quick Overview

| Item | Content |
|------|------|
| Original Indication | Not recorded in the local data |
| Predicted New Indication | Rheumatoid arthritis |
| TxGNN Prediction Score | 0.9989 |
| Evidence Level | L5 |
| New Zealand Market Status | Listed on the Pharmac Pharmaceutical Schedule (2 Community Medicines items) – Medsafe licence status is not included in this data |
| Number of Pharmac Schedule Items | 2 |
| Recommended Decision | Hold |

---

## Why is This Prediction Reasonable?

According to the Mechanism of Action and Microbiology sections of the US FDA-approved prescribing information for nitrofurantoin: "Nitrofurantoin is an antibacterial drug. […] Nitrofurantoin is reduced by a wide range of enzymes including bacterial flavoproteins to reactive intermediates which are damaging to macromolecules such as DNA and proteins." ([DailyMed: nitrofurantoin prescribing information, Somerset Therapeutics, LLC](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=dd99ba40-edff-47c3-9ee4-7e5b7774e5b5), label version 2026-01-22; accessed 2026-11-19.) Nitrofurantoin is a nitrofuran antibacterial. Its metabolites are generally understood to damage bacterial DNA and ribosomal proteins, and its efficacy in urinary tract infections is established.

This mechanism has no plausible therapeutic link to rheumatoid arthritis, which is an autoimmune inflammatory joint disease. The very high TxGNN score (0.9989) is most likely a TxGNN model (deep learning) artifact and is not supported by clinical evidence.

The retrieved literature points the other way. It describes drug-induced pulmonary fibrosis, an interaction between nitrofurantoin and methotrexate (a standard rheumatoid arthritis drug) causing irreversible pulmonary fibrosis, and an association between antibiotic use and rheumatoid arthritis flares.

---

## Clinical Trial Evidence

Currently no related clinical trials registered.

---

## Literature Evidence

| PMID | Year | Type | Journal | Key Findings |
|------|-----|------|------|---------|
| [31222078](https://pubmed.ncbi.nlm.nih.gov/31222078/) | 2019 | Cohort (self-controlled case series) | Scientific Reports | Examined the association between antibiotic use and rheumatoid arthritis flares in a UK cohort of 31,992 newly diagnosed patients |
| [35145797](https://pubmed.ncbi.nlm.nih.gov/35145797/) | 2022 | Case report | Cureus | A 94-year-old woman on long-term methotrexate developed irreversible pulmonary fibrosis after nitrofurantoin |
| [3335140](https://pubmed.ncbi.nlm.nih.gov/3335140/) | 1988 | Cohort | Chest | Interstitial lung fibrosis requiring hospitalisation in rheumatoid arthritis patients was rare and carried a poor prognosis |
| [15195196](https://pubmed.ncbi.nlm.nih.gov/15195196/) | 2004 | Review | Saudi Medical Journal | Drug-induced pulmonary fibrosis; nitrofurantoin is among the causative drugs |
| [25362778](https://pubmed.ncbi.nlm.nih.gov/25362778/) | 2014 | Review | La Revue du Praticien | Drug-induced interstitial lung diseases; nitrofurantoin is among the implicated antibiotics |
| [41635325](https://pubmed.ncbi.nlm.nih.gov/41635325/) | 2026 | Case report | Cureus | Autoimmune hepatitis versus drug-induced liver injury; nitrofurantoin is listed as a cause to rule out |
| [11937933](https://pubmed.ncbi.nlm.nih.gov/11937933/) | 2002 | Case report | Annales de Dermatologie et de Vénéréologie | Drug-induced sialadenitis; nitrofurantoin is among the reported drugs |
| [8104358](https://pubmed.ncbi.nlm.nih.gov/8104358/) | 1993 | Case report | Revue de Pneumologie Clinique | Gold salt-induced pneumonitis with CD4 alveolitis; not directly about nitrofurantoin |

None of these papers shows a therapeutic benefit of nitrofurantoin in rheumatoid arthritis.

---

## New Zealand Market Information

<!-- licenses:begin -->

| Pharmacode | Brand | Chemical | Presentation | Fully subsidised |
|------|------|------|------|------|
| 2493624 | Macrobid | Nitrofurantoin | Cap modified-release 100 mg | Yes |
| 2723670 | Nitrofurantoin Clinect | Nitrofurantoin | Tab 50 mg | Yes |

Source: Pharmac Pharmaceutical Schedule, Community Medicines (funding list). These are not Medsafe licences, and Medsafe licence status is not included in this data.

<!-- licenses:end -->

---

<!-- review:begin nz-pk-20261224-nitrofurantoin-1 -->

## Pharmacokinetics

The pharmacokinetic description below is quoted from the Pharmacokinetics section (12.3) of the US FDA-approved prescribing information for nitrofurantoin. It describes the drug substance itself, not any prediction on this page; the dosage forms and approved uses covered by that label may differ from the products funded in New Zealand.

| Phase | Quoted from the US prescribing information |
|------|------|
| Absorption | "Orally administered nitrofurantoin oral suspension is readily absorbed. Blood concentrations at therapeutic dosage are usually low." |
| Distribution | "Nitrofurantoin is highly soluble in urine. Nitrofurantoin lacks the broader tissue distribution of other therapeutic agents approved for urinary tract infections." |
| Excretion | "Nitrofurantoin is rapidly excreted in urine, to which it may impart a brown color. Following a dose regimen of 100 mg four times a day for 7 days, average urinary drug recoveries (0 hour to 24 hours) on Day 1 and Day 7 were 42.7% and 43.6%." |

Source: [DailyMed: nitrofurantoin prescribing information, Biocon Pharma Inc](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=68c718a7-2e8f-288c-37d2-053372ee61b9), label version 2024-11-14; accessed 2026-12-24.

<!-- review:end nz-pk-20261224-nitrofurantoin-1 -->

<!-- review:begin nz-lsmpc-20261225-nitrofurantoin-1 -->

## Approved Indications in New Zealand

The text below is quoted verbatim from section 4.1 Therapeutic indications of the New Zealand data sheet for Macrobid, as published by Medsafe (New Zealand Medicines and Medical Devices Safety Authority). It is the indication approved in New Zealand for that product itself — not a prediction on this page. The data sheet was matched to this page by an exact brand name from the Pharmac Schedule (Medsafe's index lists brand names, not licence numbers); other products containing the same active ingredient may have different approved indications.

> Macrobid is indicated for the treatment of acute uncomplicated urinary tract infections (acute cystitis) caused by susceptible strains of Escherichia coli or Staphylococcus saprophyticus.
> Therapy with Macrobid may be initiated before results of culture and susceptibility tests are known; therapy should be continued or altered, as appropriate, in accordance with results of the tests.

Source: [Macrobid — New Zealand data sheet (Medsafe)](https://www.medsafe.govt.nz/profs/datasheet/m/macrobidcap.pdf), section 4.1 Therapeutic indications; matched from Pharmac item 2493624; accessed 2026-12-25.

<!-- review:end nz-lsmpc-20261225-nitrofurantoin-1 -->

## Safety Considerations

- **Disease-level contraindication signals (knowledge graph, not label text)**: The knowledge graph links nitrofurantoin to the following conditions:
  - Renal: anuria, impaired renal function
  - Metabolic: diabetes mellitus, diabetic ketoacidosis, G6PD deficiency, glycogen storage disease, cystinuria, galactosemia
  - Neurological: peripheral neuropathy, peripheral nervous system disease, optic neuritis
  - Pulmonary: interstitial lung disease, pulmonary fibrosis, postinflammatory pulmonary fibrosis
  - Hepatobiliary: drug-induced liver injury, hepatitis, obstructive jaundice, biliary tract disease
  - Gastrointestinal: Clostridium difficile colitis, perinatal necrotizing enterocolitis
  - Nutritional: vitamin B12 deficiency, vitamin B deficiency, beriberi, ariboflavinosis
- **Drug Interactions**: 100 interactions were found. Those listed include:
  - Moderate: balsalazide, metronidazole, picosulfuric acid, naltrexone, rosuvastatin, simvastatin
  - Minor: anticholinergics (hyoscyamine, atropine, glycopyrronium, scopolamine and others) and magnesium-containing antacids
- **Evidence from the retrieved literature**: Reports of pulmonary toxicity (including with methotrexate), liver injury, and hemolysis or methemoglobinemia in G6PD deficiency are relevant to a rheumatoid arthritis population. Many such patients take methotrexate, and the lung is a common site of rheumatoid arthritis complications.

Please also refer to the package insert for label warnings and contraindications.

---

## Conclusion and Next Steps

**Decision: Hold**

**Rationale:**
The prediction rests only on a model score. There are no clinical trials and no literature showing benefit, and the mechanism has no plausible link to rheumatoid arthritis. The available evidence instead raises safety concerns, especially pulmonary and hepatic toxicity and the methotrexate interaction.

<!-- review:begin nz-lic-20261106-nitrofurantoin-1 -->

> **Review correction (2026-11-06)**: Originally stated: "The available evidence instead raises safety concerns, especially pulmonary and hepatic toxicity and the methotrexate interaction. The drug is marketed in New Zealand, with 3 of 3 authorisations valid." Removed: the number or status of Schedule listings stated here did not match the Pharmac Schedule data (the Pharmaceutical Schedule as of 2026-11-06). The Quick Overview and the table under New Zealand Market Information show the current Pharmac Schedule figures. Source: [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/).

<!-- review:end nz-lic-20261106-nitrofurantoin-1 -->

**To proceed, the following is needed:**
- A plausible mechanistic rationale for anti-rheumatic activity, supported by preclinical data
- Mechanism of action data and the package insert warnings and contraindications
- A safety assessment for patients on methotrexate or with pulmonary or hepatic disease

The other predicted indications reviewed (including diabetic nephropathy, sclerosing cholangitis, methemoglobinemia and several rare genetic syndromes) also have only model-prediction support. For several of them the evidence points to harm, notably methemoglobinemia, where nitrofurantoin is a documented cause. None of them supports advancing the drug.

<!-- review:begin log -->

## Review Log

Below is the review log for this page: statements checked against official Pharmac data (the New Zealand Pharmaceutical Schedule). Corrections are limited to basic factual statements; model predictions, evidence levels, and conclusions were not rewritten. A statement that mechanism-of-action data were not available was replaced with an excerpt from the cited official prescribing information or database.

| Review date | Item | Action | Source |
|------|------|------|------|
| 2026-11-06 | Removed: "The drug is marketed in New Zealand, with 3 of 3 authorisations valid" | Corrected (revised 2026-11-24; earlier version kept in the record) | [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/) |
| 2026-11-19 | "Detailed mechanism of action data is not available in the data compiled for this report" replaced with a sourced mechanism-of-action statement | Statement that mechanism-of-action data were not available replaced with a sourced excerpt | [DailyMed: nitrofurantoin prescribing information, Somerset Therapeutics, LLC](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=dd99ba40-edff-47c3-9ee4-7e5b7774e5b5) |
| 2026-12-24 | Pharmacokinetics section added (Absorption, Distribution, Excretion), quoted from the US FDA-approved prescribing information | Added a sourced section | [DailyMed: nitrofurantoin prescribing information, Biocon Pharma Inc](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=68c718a7-2e8f-288c-37d2-053372ee61b9) |
| 2026-12-25 | Section 4.1 Therapeutic indications of the New Zealand data sheet for Macrobid added as a quotation | Added a sourced section | [Macrobid — New Zealand data sheet (Medsafe)](https://www.medsafe.govt.nz/profs/datasheet/m/macrobidcap.pdf) |

<!-- review:end log -->

## Disclaimer

This content is for research purposes only and does not constitute medical advice.
Clinical validation is required before any clinical application.

---

