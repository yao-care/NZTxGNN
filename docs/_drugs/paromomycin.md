---
layout: default
title: Paromomycin
parent: Model Prediction Only (L5)
nav_order: 350
evidence_level: L5
indication_count: 8
last_modified_at: 2026-11-24
monitor_inn: "PAROMOMYCIN"
predicted_indications: ["hepatoportal sclerosis", "early-onset familial noncirrhotic portal hypertension", "hepatopulmonary syndrome", "idiopathic copper-associated cirrhosis", "primitive portal vein thrombosis", "hepatic porphyria", "acute urate nephropathy", "peritonitis"]
description: "Paromomycin: predicted new indication Hepatoportal sclerosis (evidence level L5). In New Zealand: 1 Pharmac Schedule item"
---

# Paromomycin
{: .fs-9 }

Evidence Level: **L5** | Predicted Indications: **8** 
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

## Paromomycin: Hepatoportal sclerosis
{: .text-alpha }

## One-Sentence Summary

Paromomycin is a poorly absorbed aminoglycoside antibiotic, originally used for hepatic coma and hepatic encephalopathy.
The TxGNN model (deep learning) predicts it may be effective for **hepatoportal sclerosis**, but **no clinical trials** and **no publications** currently support this specific prediction. It is a model-based prediction only.

## Quick Overview

| Item | Content |
|------|------|
| Original Indication | Not recorded in the local data |
| Predicted New Indication | Hepatoportal sclerosis |
| TxGNN Prediction Score | 0.9990 |
| Evidence Level | L5 |
| New Zealand Market Status | Listed on the Pharmac Pharmaceutical Schedule (1 Community Medicines items) – Medsafe licence status is not included in this data |
| Number of Pharmac Schedule Items | 1 |
| Recommended Decision | Hold |

## Why is This Prediction Reasonable?

ChEMBL (EMBL-EBI) records the mechanism of action of paromomycin as: Bacterial 70S ribosome inhibitor ([ChEMBL CHEMBL2206196 (paromomycin sulfate): drug mechanism](https://www.ebi.ac.uk/chembl/explore/compound/CHEMBL2206196), CC BY-SA 3.0; accessed 2026-12-01.) Based on known information, paromomycin is an oral aminoglycoside that is barely absorbed from the gut. It is used to reduce intestinal bacteria and the ammonia they produce, which is the basis for its use in hepatic encephalopathy.

Hepatoportal sclerosis is a form of non-cirrhotic portal hypertension. A link to paromomycin is speculative and could only run through the gut-liver axis (for example, gut-derived bacteria or endotoxin affecting the liver). No data compiled for this report supports that idea.

The same score (0.9990) was given to several unrelated liver and portal conditions, such as early-onset familial noncirrhotic portal hypertension, hepatopulmonary syndrome, idiopathic copper-associated cirrhosis and primitive portal vein thrombosis. The score comes from the TxGNN model (deep learning) and may reflect similarities the model learned between related diseases, not biological evidence. It should be treated as a hypothesis only.

## Clinical Trial Evidence

Currently no related clinical trials registered.

## Literature Evidence

Currently no related literature available for hepatoportal sclerosis.

For context, the second-ranked-by-literature prediction, peritonitis (score 0.9903), has 16 associated publications, but they are not about peritonitis treatment. The ten provided are mainly reviews, in vitro studies and formulation work on *Leishmania* and amoebiasis, plus one case report of amoebic colitis treated with metronidazole and paromomycin. They are indirect evidence at best.

## New Zealand Market Information

<!-- licenses:begin -->

| Pharmacode | Brand | Chemical | Presentation | Fully subsidised |
|------|------|------|------|------|
| 2434652 | Humatin | Paromomycin | Cap 250 mg | Yes |

Source: Pharmac Pharmaceutical Schedule, Community Medicines (funding list). These are not Medsafe licences, and Medsafe licence status is not included in this data.

<!-- licenses:end -->

## Safety Considerations

- **Contraindication signals from the knowledge graph (not label text)**: kidney disease, pyoureter, hearing loss disorder, and X-linked mixed deafness with perilymphatic gusher. These are consistent with the known nephrotoxicity and ototoxicity concerns of aminoglycosides.
- **Drug Interactions**: 36 interactions were found in total. Major interactions include:
  - Neuromuscular blockers: cisatracurium, atracurium, doxacurium, metocurine, mivacurium
  - Live cholera vaccine (*Vibrio cholerae* CVD 103-HgR strain)
- Moderate interactions include proton pump inhibitors (rabeprazole, omeprazole, esomeprazole, lansoprazole, dexlansoprazole), estrogens (ethinylestradiol, estradiol, mestranol), methotrexate, mycophenolate mofetil, picosulfuric acid, enflurane and indium In-111 oxyquinoline. Digoxin is a minor interaction.

Please refer to the package insert for warnings and contraindications.

## Conclusion and Next Steps

**Decision: Hold**

**Rationale:**
The prediction rests on model score alone (Evidence Level L5). There are no clinical trials or relevant publications, and the proposed mechanism is speculative. Label safety information is unavailable.

<!-- review:begin nz-lic-20261106-paromomycin-1 -->

> **Review correction (2026-11-06)**: Originally stated: "The only New Zealand authorization has been cancelled, and label safety information is unavailable." Removed: it said the Schedule listings were cancelled, discontinued, or not current, which did not match the Pharmac Schedule data (the Pharmaceutical Schedule as of 2026-11-06). The Quick Overview and the table under New Zealand Market Information show the current Pharmac Schedule figures. Source: [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/).

<!-- review:end nz-lic-20261106-paromomycin-1 -->

**To proceed, the following is needed:**
- Mechanism of action data (for example, from DrugBank)
- Package insert warnings and contraindications from Medsafe
- Preclinical or clinical evidence linking gut decontamination to hepatoportal sclerosis or non-cirrhotic portal hypertension
- A renal and hearing safety assessment given the knowledge-graph contraindication signals

<!-- review:begin log -->

## Review Log

Below is the review log for this page: statements checked against official Pharmac data (the New Zealand Pharmaceutical Schedule). Corrections are limited to basic factual statements; model predictions, evidence levels, and conclusions were not rewritten. A statement that mechanism-of-action data were not available was replaced with an excerpt from the cited official prescribing information or database.

| Review date | Item | Action | Source |
|------|------|------|------|
| 2026-11-06 | Removed: "The only New Zealand authorization has been cancelled, and l" | Corrected (revised 2026-11-24; earlier version kept in the record) | [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/) |
| 2026-12-01 | "Currently, detailed mechanism of action data is not available" replaced with a sourced mechanism-of-action statement | Statement that mechanism-of-action data were not available replaced with a sourced excerpt | [ChEMBL CHEMBL2206196 (paromomycin sulfate): drug mechanism](https://www.ebi.ac.uk/chembl/explore/compound/CHEMBL2206196) |

<!-- review:end log -->

## Disclaimer

This content is for research purposes only and does not constitute medical advice.
Clinical validation is required before any clinical application.

---

