---
layout: default
title: Temozolomide
parent: Model Prediction Only (L5)
nav_order: 440
evidence_level: L5
indication_count: 1
monitor_inn: "TEMOZOLOMIDE"
predicted_indications: ["cauda equina neoplasm"]
last_modified_at: 2026-12-01
description: "Temozolomide: predicted new indication Cauda equina neoplasm (evidence level L5). In New Zealand: 9 Pharmac Schedule items"
---

# Temozolomide
{: .fs-9 }

Evidence Level: **L5** | Predicted Indications: **1** 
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

## Temozolomide: Cauda equina neoplasm
{: .text-alpha }

## One-Sentence Summary

Temozolomide is an oral alkylating chemotherapy drug, with its original uses recorded in the knowledge graph as anaplastic astrocytoma, astrocytoma (excluding glioblastoma) and brain glioblastoma.
The TxGNN model predicts it may be effective for **cauda equina neoplasm**, but there are **0 registered clinical trials** and only **3 publications** (all case reports, only one of which relates directly to a tumour of this region). The evidence is therefore very limited.

## Quick Overview

| Item | Content |
|------|------|
| Original Indication | Not recorded in the local data |
| Predicted New Indication | Cauda equina neoplasm |
| TxGNN Prediction Score | 0.9930 |
| Evidence Level | L5 |
| New Zealand Market Status | Listed on the Pharmac Pharmaceutical Schedule (9 Community Medicines items) – Medsafe licence status is not included in this data |
| Number of Pharmac Schedule Items | 9 |
| Number of Approvals | 9 |
| Recommended Decision | Hold |

## Why is This Prediction Reasonable?

According to the Mechanism of Action section of the US FDA-approved prescribing information for temozolomide: "Temozolomide is not directly active but undergoes rapid nonenzymatic conversion at physiologic pH to the reactive compound 5-(3-methyltriazen-1-yl)-imidazole-4-carboxamide (MTIC). The cytotoxicity of MTIC is thought to be primarily due to DNA alkylation, mainly at the O 6 and N 7 positions of guanine, which causes DNA double strand breaks and results in programmed cell death." ([DailyMed: Temodar (temozolomide) prescribing information, Merck Sharp & Dohme LLC](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=046a9011-3911-4d3f-a15f-fbb56d5aad56), label version 2026-02-20; accessed 2026-11-19.) From general pharmacological knowledge, temozolomide is an oral alkylating agent that methylates DNA (at O6-guanine, N7-guanine and N3-adenine), producing cytotoxic lesions in dividing tumour cells. It crosses the blood-brain barrier. This explanation comes from general knowledge, not from the supplied record.

The original uses recorded in the knowledge graph are tumours of the central nervous system (astrocytoma and glioblastoma). Tumours of the cauda equina are also neuroectodermal tumours of the nervous system and are mostly myxopapillary ependymomas. This gives a plausible, though indirect, rationale for a similar drug response. Activity is likely influenced by MGMT promoter methylation status, which is not reported in the supplied data.

The very high TxGNN score is a computational prediction only and does not replace clinical evidence.

## Clinical Trial Evidence

Currently no related clinical trials registered.

## Literature Evidence

| PMID | Year | Type | Journal | Key Findings |
|------|-----|------|------|---------|
| [29270703](https://pubmed.ncbi.nlm.nih.gov/29270703/) | 2018 | Case report | Eur Spine J | Remarkable response to temozolomide in a relapsed spinal myxopapillary ependymoma with multiple recurrences and cerebrospinal dissemination (single case, with literature review) |
| [42760727](https://pubmed.ncbi.nlm.nih.gov/42760727/) | 2026 | Case report | Medicine | Nasal NUT carcinoma with repeated responses to multimodal treatment including radiotherapy (not a cauda equina tumour) |
| [18706663](https://pubmed.ncbi.nlm.nih.gov/18706663/) | 2009 | Case report | Neuro-Chirurgie | Atypical neuromeningeal cryptococcosis in a child treated for pontine glioma (infection case, not evidence for the predicted indication) |

Only the first report is closely related to the predicted disease. It involves a spinal myxopapillary ependymoma, a tumour type related to, but not the same as, the predicted disease. No cited study directly addresses cauda equina neoplasm itself.

<!-- review:begin nz-lic-20261106-temozolomide-1 -->

> **Review correction (2026-11-06)**: Originally stated: "There are 8 valid single-ingredient licences in total; the table shows the first 5." Removed: the number or status of Schedule listings stated here did not match the Pharmac Schedule data (the Pharmaceutical Schedule as of 2026-11-06). The Quick Overview and the table under New Zealand Market Information show the current Pharmac Schedule figures. Source: [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/).

<!-- review:end nz-lic-20261106-temozolomide-1 -->

## New Zealand Market Information

<!-- licenses:begin -->

| Pharmacode | Brand | Chemical | Presentation | Fully subsidised |
|------|------|------|------|------|
| 2388243 | Temaccord | Temozolomide | Cap 100 mg | Yes |
| 2572338 | Apo-Temozolomide | Temozolomide | Cap 100 mg | Yes |
| 2566044 | Temaccord | Temozolomide | Cap 140 mg | Yes |
| 2388251 | Temaccord | Temozolomide | Cap 20 mg | Yes |
| 2572311 | Apo-Temozolomide | Temozolomide | Cap 20 mg | Yes |
| 2388235 | Temaccord | Temozolomide | Cap 250 mg | Yes |
| 2388278 | Temaccord | Temozolomide | Cap 5 mg | Yes |
| 2689413 | Temozolomide-Taro | Temozolomide | Cap 5 mg | Yes |
| 2733188 | Temozolomide (Devatis) | Temozolomide | Cap 5 mg | Yes |

Source: Pharmac Pharmaceutical Schedule, Community Medicines (funding list). These are not Medsafe licences, and Medsafe licence status is not included in this data.

<!-- licenses:end -->

<!-- review:begin nz-lsmpc-20261225-temozolomide-1 -->

## Approved Indications in New Zealand

The text below is quoted verbatim from section 4.1 Therapeutic indications of the New Zealand data sheet for Temaccord, as published by Medsafe (New Zealand Medicines and Medical Devices Safety Authority). It is the indication approved in New Zealand for that product itself — not a prediction on this page. The data sheet was matched to this page by an exact brand name from the Pharmac Schedule (Medsafe's index lists brand names, not licence numbers); other products containing the same active ingredient may have different approved indications.

> Temaccord capsules are indicated for the treatment of
> • patients with newly diagnosed glioblastoma multiforme concomitantly with radiotherapy and then as adjuvant treatment.

Source: [Temaccord — New Zealand data sheet (Medsafe)](https://www.medsafe.govt.nz/profs/datasheet/t/temaccordcap.pdf), section 4.1 Therapeutic indications; matched from Pharmac item 2388235; accessed 2026-12-25.

<!-- review:end nz-lsmpc-20261225-temozolomide-1 -->

## Cytotoxicity

| Item | Content |
|------|------|
| Cytotoxicity Classification | Conventional cytotoxic (alkylating agent) |
| Myelosuppression Risk | Medium to high. The knowledge graph records contraindication relations with neutropenia, thrombocytopenia, pancytopenia, aplastic anaemia and lymphopenia |
| Emetogenicity Classification | Please refer to the package insert warnings and precautions |
| Handling Protection | Follow cytotoxic drug handling regulations |

<!-- review:begin nz-pk-20261224-temozolomide-1 -->

## Pharmacokinetics

The pharmacokinetic description below is quoted from the Pharmacokinetics section (12.3) of the US FDA-approved prescribing information for temozolomide. It describes the drug substance itself, not any prediction on this page; the dosage forms and approved uses covered by that label may differ from the products funded in New Zealand.

| Phase | Quoted from the US prescribing information |
|------|------|
| Absorption | "The median Tmax is 1 hour." |
| Distribution | "Temozolomide has a mean apparent volume of distribution of 0.4 L/kg (%CV = 13%). The mean percent bound of drug-related total radioactivity is 15%." |
| Elimination | "Clearance of temozolomide is about 5.5 L/hr/m 2 and the mean elimination half-life is 1.8 hours." |
| Metabolism | "Temozolomide is spontaneously hydrolyzed at physiologic pH to the active species, MTIC and to temozolomide acid metabolite. MTIC is further hydrolyzed to 5-amino-imidazole-4-carboxamide (AIC), which is known to be an intermediate in purine and nucleic acid biosynthesis, and to methylhydrazine, which is believed to be the active alkylating species." |
| Excretion | "About 38% of the administered temozolomide total radioactive dose is recovered over 7 days: 38% in urine and 0.8% in feces. The majority of the recovery of radioactivity in urine is unchanged temozolomide (6%), AIC (12%), temozolomide acid metabolite (2.3%), and unidentified polar metabolite(s) (17%)." |

Source: [DailyMed: temozolomide prescribing information, Ascend Laboratories, LLC](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=33d67bce-38ae-45fc-a858-d51167b0ecfd), label version 2025-01-09; accessed 2026-12-24.

<!-- review:end nz-pk-20261224-temozolomide-1 -->

## Safety Considerations

- **Relations recorded in the knowledge graph (not label text)**: liver failure, thrombocytopenia, neutropenia, agranulocytosis, anaemia, macrocytic anaemia, pneumocystosis, pancytopenia, lymphopenia, myelodysplastic syndrome, idiopathic aplastic anaemia, aplastic anaemia. These are not confirmed by the New Zealand package insert.
- **Drug Interactions**: The interaction query returned 100 records; the first 20 are shown in the data compiled for this report. The only graded ones are **Naltrexone** (Moderate) and **Levofloxacin** (Minor). Others listed with an unknown severity level include pantoprazole, omeprazole, lansoprazole, morphine, metformin, prednisone, hydrocortisone and amphotericin B.

Please refer to the package insert for warnings and contraindications.

## Conclusion and Next Steps

**Decision: Hold**

**Rationale:**
No clinical trials are registered, and the only directly relevant publication is a single case report of a related spinal tumour (myxopapillary ependymoma). No cited study directly addresses cauda equina neoplasm, so the evidence level is L5. The high TxGNN score and the plausible mechanism justify further research but not clinical adoption.

**To proceed, the following is needed:**
- Clinical studies or case series in cauda equina tumours (especially myxopapillary ependymoma), including MGMT status
- Detailed mechanism of action data
- Medsafe package insert warnings and contraindications, to complete safety screening
- A myelosuppression monitoring plan and review of the interacting drugs

<!-- review:begin log -->

## Review Log

Below is the review log for this page: statements checked against official Pharmac data (the New Zealand Pharmaceutical Schedule). Corrections are limited to basic factual statements; model predictions, evidence levels, and conclusions were not rewritten. A statement that mechanism-of-action data were not available was replaced with an excerpt from the cited official prescribing information or database.

| Review date | Item | Action | Source |
|------|------|------|------|
| 2026-11-06 | Removed: "There are 8 valid single-ingredient licences in total; the table shows the first 5" | Corrected (revised 2026-11-24; earlier version kept in the record) | [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/) |
| 2026-11-19 | "Detailed mechanism of action data is not available in the data compiled for this report" replaced with a sourced mechanism-of-action statement | Statement that mechanism-of-action data were not available replaced with a sourced excerpt | [DailyMed: Temodar (temozolomide) prescribing information, Merck Sharp & Dohme LLC](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=046a9011-3911-4d3f-a15f-fbb56d5aad56) |
| 2026-12-24 | Pharmacokinetics section added (Absorption, Distribution, Elimination, Metabolism, Excretion), quoted from the US FDA-approved prescribing information | Added a sourced section | [DailyMed: temozolomide prescribing information, Ascend Laboratories, LLC](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=33d67bce-38ae-45fc-a858-d51167b0ecfd) |
| 2026-12-25 | Section 4.1 Therapeutic indications of the New Zealand data sheet for Temaccord added as a quotation | Added a sourced section | [Temaccord — New Zealand data sheet (Medsafe)](https://www.medsafe.govt.nz/profs/datasheet/t/temaccordcap.pdf) |

<!-- review:end log -->

## Disclaimer

This content is for research purposes only and does not constitute medical advice.
Clinical validation is required before any clinical application.

---

