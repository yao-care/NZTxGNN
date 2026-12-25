---
layout: default
title: Carbamazepine
parent: Model Prediction Only (L5)
nav_order: 84
evidence_level: L5
indication_count: 3
monitor_inn: "CARBAMAZEPINE"
predicted_indications: ["trigeminal nerve neoplasm", "beta-ketothiolase deficiency", "Rett syndrome, congenital variant"]
last_modified_at: 2026-11-24
description: "Carbamazepine: predicted new indication trigeminal nerve neoplasm (evidence level L5). In New Zealand: 6 Pharmac Schedule items"
---

# Carbamazepine
{: .fs-9 }

Evidence Level: **L5** | Predicted Indications: **3** 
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

## Carbamazepine: Sodium channel–blocking anticonvulsant → trigeminal nerve neoplasm
{: .text-alpha }

## One-Sentence Summary

Carbamazepine is a sodium channel–blocking anticonvulsant. The TxGNN model predicts it may be relevant for **trigeminal nerve neoplasm**, but the data compiled for this report include **no clinical trials** and **20 publications**, none of which show that the drug acts on the tumour itself. The literature is mostly case reports of tumour-related facial nerve pain in which carbamazepine relieved symptoms only.

## Quick Overview

| Item | Content |
|------|------|
| Original Indication | Not recorded in the local data |
| Predicted New Indication | trigeminal nerve neoplasm |
| TxGNN Prediction Score | 1.0000 |
| Evidence Level | L5 |
| New Zealand Market Status | Listed on the Pharmac Pharmaceutical Schedule (6 Community Medicines items) – Medsafe licence status is not included in this data |
| Number of Pharmac Schedule Items | 6 |
| Recommended Decision | Hold |

## Why is This Prediction Reasonable?

According to the Mechanism of Action section of the US FDA-approved prescribing information for carbamazepine: "Tegretol has demonstrated anticonvulsant properties in rats and mice with electrically and chemically induced seizures. It appears to act by reducing polysynaptic responses and blocking the post-tetanic potentiation. […] The principal metabolite of Tegretol, carbamazepine-10,11-epoxide, has anticonvulsant activity as demonstrated in several in vivo animal models of seizures." ([DailyMed: Tegretol (carbamazepine) prescribing information, Novartis Pharmaceuticals Corporation](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=8d409411-aa9f-4f3a-a52c-fbcb0c3ec053), label version 2026-08-20; accessed 2026-11-19.) Carbamazepine is widely known as a voltage-gated sodium channel blocker. This is general pharmacology and is not drawn from the data compiled for this report.

The retrieved literature mainly describes trigeminal neuralgia caused by tumours or masses near the nerve, such as schwannoma, meningioma, lipoma, dermoid cyst, pituitary adenoma and lymphoma. In these reports carbamazepine was given for the nerve pain. In several cases it was ineffective or poorly tolerated, and the underlying mass needed surgery or other treatment. Nothing indicates that carbamazepine affects the neoplasm itself.

The high TxGNN score most likely reflects closeness to trigeminal neuralgia in the model's data rather than any antitumour effect. The prediction should be read as a symptom-related association, not as evidence of disease-modifying activity.

## Clinical Trial Evidence

Currently no related clinical trials registered.

## Literature Evidence

None of the publications below tests carbamazepine as a treatment for trigeminal nerve neoplasm. They are reviews and case reports of related conditions.

| PMID | Year | Type | Journal | Key Findings |
|------|-----|------|------|---------|
| [36824641](https://pubmed.ncbi.nlm.nih.gov/36824641/) | 2022 | Review | Acta Clin Croat | Treatment options for trigeminal neuralgia, which may be caused by vascular compression or a tumour |
| [17997704](https://pubmed.ncbi.nlm.nih.gov/17997704/) | 2007 | Review | Expert Rev Neurother | Overview of medical and surgical treatments for trigeminal neuralgia |
| [30741017](https://pubmed.ncbi.nlm.nih.gov/30741017/) | 2023 | Case report | Br J Neurosurg | Primary lymphoma of the trigeminal nerve with facial pain; carbamazepine did not improve symptoms |
| [25968963](https://pubmed.ncbi.nlm.nih.gov/25968963/) | 2015 | Case report/Review | World Neurosurg | Trigeminal neuralgia caused by venous angioma |
| [33989821](https://pubmed.ncbi.nlm.nih.gov/33989821/) | 2021 | Case report | World Neurosurg | Petroclival meningioma causing trigeminal neuralgia, resected surgically |
| [25433061](https://pubmed.ncbi.nlm.nih.gov/25433061/) | 2014 | Case report | No Shinkei Geka | Cerebellopontine angle lipoma; carbamazepine pain control limited by side effects |
| [15235745](https://pubmed.ncbi.nlm.nih.gov/15235745/) | 2004 | Case report | Arq Neuropsiquiatr | Primary melanoma of Meckel's cave; pain not relieved by carbamazepine |
| [25142539](https://pubmed.ncbi.nlm.nih.gov/25142539/) | 2014 | Case report | Rinsho Shinkeigaku | Lymphoma spreading along the trigeminal nerve presenting as neuralgia; initial improvement on carbamazepine, later ineffective |
| [3181365](https://pubmed.ncbi.nlm.nih.gov/3181365/) | 1988 | Preclinical | Exp Neurol | Carbamazepine inhibited spontaneous activity in experimental rat neuromas, a nerve-signalling effect and not antitumour |
| [23796885](https://pubmed.ncbi.nlm.nih.gov/23796885/) | 2012 | Case report | Pediatr Neurosurg | Cerebellopontine angle lipoma with trigeminal neuralgia in a child |

## New Zealand Market Information

<!-- licenses:begin -->

| Pharmacode | Brand | Chemical | Presentation | Fully subsidised |
|------|------|------|------|------|
| 503649 | Tegretol | Carbamazepine | Oral liq 20 mg per ml | Yes |
| 2291657 | Tegretol | Carbamazepine | Tab 200 mg | Yes |
| 680931 | Tegretol | Carbamazepine | Tab 400 mg | Yes |
| 2649098 | Tegretol CR | Carbamazepine | Tab long-acting 200 mg | Yes |
| 715832 | Tegretol CR | Carbamazepine | Tab long-acting 200 mg | Yes |
| 715840 | Tegretol CR | Carbamazepine | Tab long-acting 400 mg | Yes |

Source: Pharmac Pharmaceutical Schedule, Community Medicines (funding list). These are not Medsafe licences, and Medsafe licence status is not included in this data.

<!-- licenses:end -->

<!-- review:begin nz-pk-20261224-carbamazepine-1 -->

## Pharmacokinetics

The pharmacokinetic description below is quoted from the Pharmacokinetics section (12.3) of the US FDA-approved prescribing information for carbamazepine. It describes the drug substance itself, not any prediction on this page; the dosage forms and approved uses covered by that label may differ from the products funded in New Zealand.

| Phase | Quoted from the US prescribing information |
|------|------|
| Absorption | "Following a single 200 mg oral extended-release dose of carbamazepine, peak plasma concentration was 1.9 ± 0.3 mcg/mL and the time to reach the peak was 19 ± 7 hours. Following repeat dose administration (800 mg every 12 hours), the peak levels were 11.0 ± 2.5 mcg/mL and the time to reach the peak was 5.9 ± 1.8 hours." |
| Elimination | "After oral administration of 14 C-carbamazepine, 72% of the administered radioactivity was found in the urine and 28% was found in the feces. This urinary radioactivity was composed largely of hydroxylated and conjugated metabolites, with only 3% of unchanged carbamazepine." |
| Metabolism | "In vitro data indicate carbamazepine is metabolized mainly by cytochrome P450 (CYP) 3A4 to the active carbamazepine-10,11-epoxide, which is further metabolized to the transdiol by epoxide hydrolase. Human microsomal epoxide hydrolase has been identified as the enzyme responsible for the formation of the 10,11-transdiol derivative from carbamazepine-10,11-epoxide." |

Source: [DailyMed: Equetro (carbamazepine) prescribing information, Validus Pharmaceuticals LLC](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=be478f3c-40f6-47cc-8ab9-f420a9372b1c), label version 2025-08-19; accessed 2026-12-24.

<!-- review:end nz-pk-20261224-carbamazepine-1 -->

<!-- review:begin nz-lsmpc-20261225-carbamazepine-1 -->

## Approved Indications in New Zealand

The text below is quoted verbatim from section 4.1 Therapeutic indications of the New Zealand data sheet for Tegretol CR, as published by Medsafe (New Zealand Medicines and Medical Devices Safety Authority). It is the indication approved in New Zealand for that product itself — not a prediction on this page. The data sheet was matched to this page by an exact brand name from the Pharmac Schedule (Medsafe's index lists brand names, not licence numbers); other products containing the same active ingredient may have different approved indications.

> • Epilepsy
> – Complex or simple partial seizures (with or without loss of consciousness) with or without secondary generalization.

Source: [Tegretol CR — New Zealand data sheet (Medsafe)](https://www.medsafe.govt.nz/profs/datasheet/t/Tegretoltabsyrup.pdf), section 4.1 Therapeutic indications; matched from Pharmac item 2649098; accessed 2026-12-25.

<!-- review:end nz-lsmpc-20261225-carbamazepine-1 -->

## Safety Considerations

- **Drug Interactions**: The interaction screen returned 100 records. Major-level examples are clarithromycin and eliglustat. Moderate-level examples include doxycycline, hydrocortisone, dexamethasone, bupropion, aprepitant, morphine, metronidazole and cimetidine.

Please refer to the package insert for other safety information.

## Conclusion and Next Steps

**Decision: Hold**

**Rationale:**
No trial or publication studies carbamazepine in trigeminal nerve neoplasm. The literature shows only symptomatic relief of tumour-associated neuralgia, so the high model score is not backed by evidence of an effect on the tumour.

**To proceed, the following is needed:**
- Evidence of antitumour or disease-modifying activity in preclinical or clinical studies
- Mechanism of action data
- Package insert warnings and contraindications for a safety review

<!-- review:begin nz-lic-20261106-carbamazepine-1 -->

> **Review correction (2026-11-06)**: Originally stated: "Package insert warnings and contraindications for a safety review / Clarification of which New Zealand licences are currently valid" Removed: the number or status of Schedule listings stated here did not match the Pharmac Schedule data (the Pharmaceutical Schedule as of 2026-11-06). The Quick Overview and the table under New Zealand Market Information show the current Pharmac Schedule figures. Source: [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/).

<!-- review:end nz-lic-20261106-carbamazepine-1 -->

<!-- review:begin log -->

## Review Log

Below is the review log for this page: statements checked against official Pharmac data (the New Zealand Pharmaceutical Schedule). Corrections are limited to basic factual statements; model predictions, evidence levels, and conclusions were not rewritten. A statement that mechanism-of-action data were not available was replaced with an excerpt from the cited official prescribing information or database.

| Review date | Item | Action | Source |
|------|------|------|------|
| 2026-11-06 | Removed: "Clarification of which New Zealand licences are currently valid" | Corrected (revised 2026-11-24; earlier version kept in the record) | [Pharmac Pharmaceutical Schedule](https://schedule.pharmac.govt.nz/) |
| 2026-11-19 | "Currently, detailed mechanism of action data is not available" replaced with a sourced mechanism-of-action statement | Statement that mechanism-of-action data were not available replaced with a sourced excerpt | [DailyMed: Tegretol (carbamazepine) prescribing information, Novartis Pharmaceuticals Corporation](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=8d409411-aa9f-4f3a-a52c-fbcb0c3ec053) |
| 2026-12-24 | Pharmacokinetics section added (Absorption, Elimination, Metabolism), quoted from the US FDA-approved prescribing information | Added a sourced section | [DailyMed: Equetro (carbamazepine) prescribing information, Validus Pharmaceuticals LLC](https://dailymed.nlm.nih.gov/dailymed/lookup.cfm?setid=be478f3c-40f6-47cc-8ab9-f420a9372b1c) |
| 2026-12-25 | Section 4.1 Therapeutic indications of the New Zealand data sheet for Tegretol CR added as a quotation | Added a sourced section | [Tegretol CR — New Zealand data sheet (Medsafe)](https://www.medsafe.govt.nz/profs/datasheet/t/Tegretoltabsyrup.pdf) |

<!-- review:end log -->

## Disclaimer

This content is for research purposes only and does not constitute medical advice.
Clinical validation is required before any clinical application.

---

