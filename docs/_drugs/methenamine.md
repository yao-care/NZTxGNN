---
layout: default
title: Methenamine
parent: Model Prediction Only (L5)
nav_order: 289
evidence_level: L5
indication_count: 4
last_modified_at: 2026-11-24
monitor_inn: "METHENAMINE"
predicted_indications: ["Ureaplasma urethritis", "gonococcal urethritis", "uterine inflammatory disease", "xanthogranulomatous pyelonephritis"]
description: "Methenamine: predicted new indication Ureaplasma urethritis (evidence level L5). In New Zealand: 2 Pharmac Schedule items"
---

# Methenamine
{: .fs-9 }

Evidence Level: **L5** | Predicted Indications: **4** 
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

## Methenamine: Ureaplasma urethritis
{: .text-alpha }

## One-Sentence Summary

Methenamine is a urinary antiseptic originally used for urinary tract infection.
The TxGNN model predicts it may be effective for **Ureaplasma urethritis**,
but **no clinical trials and no supporting publications** were found, so this is a computational prediction only.

## Quick Overview

| Item | Content |
|------|------|
| Original Indication | Not recorded in the local data |
| Predicted New Indication | Ureaplasma urethritis |
| TxGNN Prediction Score | 0.9979 |
| Evidence Level | L5 |
| New Zealand Market Status | Listed on the Pharmac Pharmaceutical Schedule (2 Community Medicines items) – Medsafe licence status is not included in this data |
| Number of Pharmac Schedule Items | 2 |
| Recommended Decision | Hold |

## Why is This Prediction Reasonable?

ChEMBL (EMBL-EBI) records the mechanism of action of methenamine as: DNA inhibitor ([ChEMBL CHEMBL1201104 (methenamine hippurate): drug mechanism](https://www.ebi.ac.uk/chembl/explore/compound/CHEMBL1201104), CC BY-SA 3.0; accessed 2026-12-01.) Based on general pharmacology, methenamine is a urinary antiseptic prodrug. In acidic urine (pH below 6) it breaks down into formaldehyde, which has nonspecific antibacterial activity. Its efficacy in urinary tract infection is the basis for the prediction.

Urethritis is also a lower urinary or genital tract infection, so a conceptual link exists. However, the link is weak in practice:

- Ureaplasma has no cell wall and lives mainly inside cells or attached to mucosal surfaces.
- Urine contact time in the urethra is short, and urine acidification is unreliable, so effective formaldehyde exposure is doubtful.

The high TxGNN score is a model output only and is not backed by trials or literature.

### Other Predicted Indications (for reference)

| Predicted Indication | TxGNN Score | Evidence Level | Assessment |
|------|------|------|------|
| Gonococcal urethritis | 0.9979 | L5 | Mucosal infection treated with systemic antibiotics. Transient urinary antiseptic exposure and the need for reliable cure make methenamine unsuitable. |
| Uterine inflammatory disease | 0.9977 | L5 | Methenamine does not reach uterine tissue at effective levels. The only article retrieved is a report on actinomycotic endometritis, which does not address methenamine efficacy. |
| Xanthogranulomatous pyelonephritis | 0.9973 | L5 | Methenamine acts only in bladder urine and does not reach renal tissue. The only article retrieved is a pathology survey with no methenamine evidence. |

## Clinical Trial Evidence

Currently no related clinical trials registered.

## Literature Evidence

Currently no literature directly supports the top predicted indication (Ureaplasma urethritis).

Two articles were retrieved for lower-ranked predictions. Neither provides evidence of methenamine efficacy:

| PMID | Year | Type | Journal | Key Findings |
|------|-----|------|------|---------|
| [29369919](https://pubmed.ncbi.nlm.nih.gov/29369919/) | 2019 | Case report/Review | Int J Gynecol Pathol | Seven cases of actinomycotic endometritis, mostly with a long-standing intrauterine device. Describes the disease only; no methenamine treatment data. |
| [19642728](https://pubmed.ncbi.nlm.nih.gov/19642728/) | 2009 | Pathology case series/Review | Arch Pathol Lab Med | Nonneoplastic kidney diseases in tumour nephrectomy specimens. No methenamine evidence. |

## New Zealand Market Information

<!-- licenses:begin -->

| Pharmacode | Brand | Chemical | Presentation | Fully subsidised |
|------|------|------|------|------|
| 209538 | Hiprex | Methenamine (hexamine) hippurate | Tab 1 g | Yes |
| 2671077 | Hiprex | Methenamine (hexamine) hippurate | Tab 1 g | Yes |

Source: Pharmac Pharmaceutical Schedule, Community Medicines (funding list). These are not Medsafe licences, and Medsafe licence status is not included in this data.

<!-- licenses:end -->

<!-- review:begin nz-lsmpc-20261225-methenamine-1 -->

## Approved Indications in New Zealand

The text below is quoted verbatim from section 4.1 Therapeutic indications of the New Zealand data sheet for Hiprex, as published by Medsafe (New Zealand Medicines and Medical Devices Safety Authority). It is the indication approved in New Zealand for that product itself — not a prediction on this page. The data sheet was matched to this page by an exact brand name from the Pharmac Schedule (Medsafe's index lists brand names, not licence numbers); other products containing the same active ingredient may have different approved indications.

> Methenamine hippurate tablets are indicated for prophylaxis or suppression of bacteriuria associated with recurrent infection of the urinary tract.

Source: [Hiprex — New Zealand data sheet (Medsafe)](https://www.medsafe.govt.nz/profs/datasheet/h/hiprextab.pdf), section 4.1 Therapeutic indications; matched from Pharmac item 209538; accessed 2026-12-25.

<!-- review:end nz-lsmpc-20261225-methenamine-1 -->

## Safety Considerations

- **Drug Interactions**: 14 interactions were identified. The main ones are:
  - **Major**: sulfasalazine and sulfamethizole (sulfonamides can form an insoluble precipitate with formaldehyde in urine).
  - **Moderate**: urinary alkalinising agents and antacids, including sodium bicarbonate, sodium citrate, sodium acetate, potassium citrate, tromethamine, calcium carbonate, aluminium hydroxide, magaldrate, and magnesium carbonate, hydroxide and oxide. These raise urine pH and reduce formaldehyde release. Picosulfuric acid is also listed as moderate.
- **Conditions flagged in the knowledge graph (not label text)**: liver disease or failure, kidney disease, congestive heart failure, diabetes mellitus and diabetic ketoacidosis, G6PD deficiency, and others. These come from drug-disease contraindication links in the knowledge graph and must be verified against the official label.

Package insert warnings and contraindications were not available and should be consulted.

## Conclusion and Next Steps

**Decision: Hold**

**Rationale:**
The prediction rests on a model score alone (L5), with no trials and no supporting literature. Methenamine's action is limited to acidic bladder urine, which makes effective exposure doubtful for Ureaplasma or gonococcal urethritis.

**To proceed, the following is needed:**
- Package insert warnings and contraindications from Medsafe
- Detailed mechanism of action data (for example from DrugBank)
- In vitro susceptibility data for Ureaplasma against formaldehyde or methenamine under urinary conditions
- Evidence on urethral formaldehyde exposure and urine acidification
- Clarification of whether the product is currently available

<!-- review:begin nz-lic-20261106-methenamine-1 -->

> **Review correction (2026-11-06)**: Originally stated: "Clarification of why both New Zealand licences were cancelled and whether the product is currently available" Removed: the number or status of Schedule listings stated here did not match the Pharmac Schedule data (the Pharmaceutical Schedule as of 2026-11-06). The Quick Overview and the table under New Zealand Market Information show the current Pharmac Schedule figures. Source: [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/).

<!-- review:end nz-lic-20261106-methenamine-1 -->

<!-- review:begin log -->

## Review Log

Below is the review log for this page: statements checked against official Pharmac data (the New Zealand Pharmaceutical Schedule). Corrections are limited to basic factual statements; model predictions, evidence levels, and conclusions were not rewritten. A statement that mechanism-of-action data were not available was replaced with an excerpt from the cited official prescribing information or database.

| Review date | Item | Action | Source |
|------|------|------|------|
| 2026-11-06 | Removed: "why both New Zealand licences were cancelled and" | Corrected (revised 2026-11-24; earlier version kept in the record) | [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/) |
| 2026-12-01 | "Detailed mechanism of action data is not available in the data compiled for this report" replaced with a sourced mechanism-of-action statement | Statement that mechanism-of-action data were not available replaced with a sourced excerpt | [ChEMBL CHEMBL1201104 (methenamine hippurate): drug mechanism](https://www.ebi.ac.uk/chembl/explore/compound/CHEMBL1201104) |
| 2026-12-25 | Section 4.1 Therapeutic indications of the New Zealand data sheet for Hiprex added as a quotation | Added a sourced section | [Hiprex — New Zealand data sheet (Medsafe)](https://www.medsafe.govt.nz/profs/datasheet/h/hiprextab.pdf) |

<!-- review:end log -->

## Disclaimer

This content is for research purposes only and does not constitute medical advice.
Clinical validation is required before any clinical application.

---

